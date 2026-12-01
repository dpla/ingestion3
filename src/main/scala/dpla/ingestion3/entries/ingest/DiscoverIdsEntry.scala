package dpla.ingestion3.entries.ingest

import com.typesafe.config.ConfigFactory
import dpla.ingestion3.confs.{ConfUtils, Ingestion3Conf, i3Conf}
import dpla.ingestion3.harvesters.api.{DiscoveryResult, PrimoIdDiscovery}
import dpla.ingestion3.harvesters.api.PrimoIdDiscovery.messageOf
import org.apache.logging.log4j.LogManager
import org.rogach.scallop.{ScallopConf, ScallopOption}

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** Entry point for Primo `newrecords` id discovery.
  *
  * {{{
  *   --conf    path to i3.conf
  *   --output  data root (ids are written to <root>/<hub>/discovery/)
  *   --name    hub short name, or `all` for every hub with discovery enabled
  * }}}
  *
  * Runs outside Spark on purpose: this makes a handful of HTTP requests and
  * writes a text file, and a SparkSession would cost more to start than the work
  * costs to do.
  *
  * Exit status is the contract the scheduler reads -- `1` means at least one hub
  * failed or came back incomplete, so the run is never quietly half-done. Ids
  * found before a failure are still written; losing them would defeat the point.
  */
object DiscoverIdsEntry extends ConfUtils {

  private val logger = LogManager.getLogger(this.getClass)

  val AllHubs = "all"

  def main(args: Array[String]): Unit = {
    val cmdArgs = new DiscoverCmdArgs(args)
    val confFile = cmdArgs.getConfigFile
    val dataRoot = cmdArgs.getOutput
    val requested = cmdArgs.getProviderName

    // `--ifEnabled` is for callers that name a hub without knowing whether it is
    // on this harvest path -- a full harvest banking fresh ids before it reads
    // its seed, say. Without it, naming a disabled hub is an error, because
    // doing so by hand is nearly always a mistake.
    val tolerateDisabled = cmdArgs.getIfEnabled

    // A hub whose flag is neither on nor off is not run, and is not skipped
    // quietly either: it fails the run, because the scheduler reads only the
    // exit status and a hub left out over a typo would otherwise stay green
    // while its records aged out of the window.
    val named = !requested.equalsIgnoreCase(AllHubs)
    val selection =
      if (named) HubSelection(Seq(requested), Seq.empty) else selectHubs(confFile)
    val hubs = selection.enabled
    val misconfigured = selection.misconfigured.map { case (hub, problem) =>
      s"$hub: harvest.discovery.enabled $problem. Discovery did NOT run for it; fix the value in $confFile."
    }

    if (hubs.isEmpty && misconfigured.isEmpty) {
      logger.warn(
        s"No hubs have harvest.discovery.enabled = true in $confFile. Nothing to do."
      )
      return
    }

    logger.info(s"Discovery for ${hubs.size} hub(s): ${hubs.mkString(", ")}")

    // Strictness belongs to "the operator named this hub", not to "the list came
    // back with one entry in it" -- an `all` run that resolves to a single hub is
    // still an `all` run.
    val outcomes = hubs.map(hub =>
      hub -> runOne(hub, confFile, dataRoot, explicit = named && !tolerateDisabled)
    )

    val failures = misconfigured ++ outcomes.collect {
      case (hub, Failure(e))                        => s"$hub: ${messageOf(e)}"
      case (hub, Success(Some(r))) if !r.complete   => s"$hub: ${r.shortfalls.mkString("; ")}"
    }

    logger.info("=" * 78)
    outcomes.foreach {
      case (_, Success(Some(r))) => logger.info(r.summary)
      case (hub, Success(None))  => logger.info(s"$hub discovery: skipped (not enabled)")
      case (hub, Failure(e))     => logger.error(s"$hub discovery: FAILED -- ${messageOf(e)}")
    }
    logger.info("=" * 78)

    if (failures.nonEmpty) {
      logger.error(s"${failures.size} hub(s) did not complete:")
      failures.foreach(f => logger.error(s"  $f"))
      // The scheduler alerts on a non-zero exit; a partial discovery that
      // reported success would let ids fall out of the window unnoticed, which
      // is the exact failure this job exists to prevent.
      System.exit(1)
    }
  }

  /** Runs one hub. `None` means the hub is configured but switched off. */
  private[ingest] def runOne(
      hub: String,
      confFile: String,
      dataRoot: String,
      explicit: Boolean
  ): Try[Option[DiscoveryResult]] = Try {
    val providerConf: i3Conf = new Ingestion3Conf(confFile, Some(hub)).load()

    val flag = providerConf.harvest.discovery.enabled
    flag.filterNot(isRecognised).foreach { value =>
      throw new RuntimeException(
        s"$hub has harvest.discovery.enabled = '$value', which is neither on nor off. Fix the value in i3.conf."
      )
    }
    if (!isEnabled(flag)) {
      // Naming a disabled hub is almost always a mistake worth surfacing;
      // skipping it inside an `all` run is routine.
      if (explicit)
        throw new RuntimeException(
          s"$hub has harvest.discovery.enabled = false (or unset). Enable it in " +
            s"i3.conf, or run a hub that is enabled."
        )
      logger.info(s"$hub: discovery not enabled; skipping")
      None
    } else {
      Some(new PrimoIdDiscovery(hub, providerConf, dataRoot).run())
    }
  }

  /** The hubs an `all` run covers.
    *
    * @param enabled       hubs with `harvest.discovery.enabled` on, sorted
    * @param misconfigured hubs whose flag is set to something that is neither
    *                      on nor off, or cannot be read, each with what is
    *                      wrong. Never run, and never silently skipped.
    */
  private[ingest] case class HubSelection(enabled: Seq[String], misconfigured: Seq[(String, String)])

  /** Reads every top-level hub's `harvest.discovery.enabled`.
    *
    * Read from the parsed and resolved conf -- the same reading
    * [[dpla.ingestion3.confs.Ingestion3Conf]] gives a named hub -- and not by
    * pattern-matching the file text, so a hub cannot be missed because of
    * formatting or because its flag is a substitution. An absent flag or a
    * plain off is simply not enabled.
    */
  private[ingest] def selectHubs(confFile: String): HubSelection = {
    ConfigFactory.invalidateCaches()
    val contents = getConfigContents(confFile).getOrElse(
      throw new RuntimeException(s"Unable to load configuration file at $confFile")
    )
    val config = ConfigFactory.parseString(contents).resolve()
    val flags = config.root().keySet().asScala.toSeq.sorted.map { hub =>
      val path = s"$hub.harvest.discovery.enabled"
      hub -> Try(if (config.hasPath(path)) Some(config.getString(path)) else None)
    }
    HubSelection(
      enabled = flags.collect { case (hub, Success(raw)) if isEnabled(raw) => hub },
      misconfigured = flags.collect {
        case (hub, Success(Some(value))) if !isRecognised(value) => hub -> s"is '$value', which is neither on nor off"
        case (hub, Failure(e))                                   => hub -> s"could not be read (${messageOf(e)})"
      }
    )
  }

  /** Top-level hub keys with `harvest.discovery.enabled = true`. */
  private[ingest] def enabledHubs(confFile: String): Seq[String] = selectHubs(confFile).enabled

  /** HOCON permits `true`, `"true"`, `yes` and `on`; treat anything else as off
    * so a typo disables a hub loudly rather than enabling it silently.
    */
  private[ingest] def isEnabled(raw: Option[String]): Boolean = PrimoIdDiscovery.isOn(raw)

  /** True for a value that plainly means on or off. */
  private[ingest] def isRecognised(raw: String): Boolean = {
    val v = Option(raw).getOrElse("").trim.toLowerCase
    PrimoIdDiscovery.OnValues(v) || PrimoIdDiscovery.OffValues(v)
  }
}

private class DiscoverCmdArgs(arguments: Seq[String]) extends ScallopConf(arguments) {
  val output: ScallopOption[String] =
    opt[String]("output", required = true, noshort = true, validate = _.nonEmpty)

  private val configFile: ScallopOption[String] = opt[String](
    "conf",
    required = true,
    noshort = true,
    validate = _.endsWith(".conf"),
    descr = "Configuration file must end with .conf"
  )

  val providerName: ScallopOption[String] = opt[String](
    "name",
    required = true,
    noshort = true,
    validate = _.nonEmpty,
    descr = "Hub short name, or `all` for every hub with discovery enabled"
  )

  private val ifEnabled: ScallopOption[Boolean] = toggle(
    "ifEnabled",
    default = Some(false),
    noshort = true,
    descrYes = "Skip a named hub that has discovery disabled instead of failing"
  )

  def getConfigFile: String = configFile.toOption
    .getOrElse(throw new RuntimeException("No configuration file specified."))

  def getOutput: String = output.toOption
    .getOrElse(throw new RuntimeException("No output specified."))

  def getProviderName: String = providerName.toOption
    .getOrElse(throw new RuntimeException("No provider name specified."))

  def getIfEnabled: Boolean = ifEnabled.toOption.getOrElse(false)

  verify()
}
