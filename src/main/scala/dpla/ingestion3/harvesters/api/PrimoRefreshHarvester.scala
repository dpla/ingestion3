package dpla.ingestion3.harvesters.api

import dpla.ingestion3.confs.i3Conf
import dpla.ingestion3.harvesters.SeedsFromPreviousHarvest
import dpla.ingestion3.model.AVRO_MIME_JSON
import dpla.ingestion3.utils.Utils
import org.apache.avro.generic.GenericData
import org.apache.hadoop.fs.{Path => HPath}
import org.apache.logging.log4j.LogManager
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s.JsonAST.JValue
import org.json4s.jackson.JsonMethods.{compact, parse, render}

import java.net.URL
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, Executors, TimeUnit}
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

/** Harvests a Primo hub by looking up known record ids one at a time.
  *
  * WHY THIS EXISTS
  * ---------------
  * The Primo Search API caps how deep any single query can page: a couple of
  * thousand records at most, a few hundred on some tenants, and the figure has
  * moved more than once. A harvester that pages one big query by offset
  * therefore retrieves the first few hundred or few thousand records and
  * reports SUCCESS -- a silent 98% shortfall of exactly this kind reached
  * production in February 2026.
  *
  * A single record IS retrievable by id, and no offset applies to a one-record
  * result. So this harvests by looking up every id we already know. Coverage of
  * the known set is exact by construction: one lookup per id, and ids that
  * return no document are recorded as gone (removal candidates for the index).
  *
  * It is one harvester for every Primo hub on this path. A hub's view and base
  * query are configuration (see [[PrimoRefreshHarvester.RefreshSettings]]).
  * What else a tenant differs on -- how a single record is asked for, how deep
  * a query may page, how an oversized result can be sliced -- is not assumed
  * from config or from the hub's name: it is established against the tenant at
  * the start of each run, and re-established when the tenant changes. Moving a
  * hub onto this path is a profile line and two lines of i3.conf.
  *
  * DISCOVERY
  * ---------
  * A seeded lookup cannot, by itself, find an id we do not already hold.
  * [[PrimoIdDiscovery]] asks the tenant's `newrecords` facet for everything
  * added inside its window (90 days at most), slicing the window by whatever
  * method covers it when it holds more records than the tenant will page, and
  * banks the ids as files under `<hub>/discovery/`.
  *
  * That runs weekly on its own schedule (`scripts/discover.sh`, GitHub
  * Actions), so the window is never the binding constraint. This harvester
  * also runs it once at the start of every harvest, and then seeds from the
  * previous harvest PLUS every banked id. The in-harvest pass does not depend
  * on `harvest.discovery.enabled`; that flag only opts a hub into the weekly
  * job.
  *
  * WHAT THIS STILL DOES NOT GUARANTEE
  * ----------------------------------
  * This is a workaround for the offset cap, not a complete harvest:
  *
  *   - `newrecords` tops out at 90 days. Records added while discovery was not
  *     running for longer than that are invisible to it and, if never seeded,
  *     are missed permanently.
  *   - `newrecords` only flags records that are NEW TO PRIMO. A record that
  *     already existed and was later added to the set a hub publishes to DPLA
  *     is not new, never appears in the window, and cannot be discovered.
  *     (Seen in November 2026: 65 long-standing Getty records had entered its
  *     DPLA facet without ever being flagged.)
  *   - A corpus that cannot be partitioned cannot be enumerated to find such
  *     records.
  *
  * THE TALLY CHECK
  * ---------------
  * Once the lookups are done, the record count is compared with the tenant's
  * own `info.total` for the hub's base query. A shortfall beyond the configured
  * tolerance fails the harvest. This is the one check measured against the
  * source rather than against the seed, so it is the one that can notice the
  * gaps above -- it says records are missing, though not which.
  *
  * THE SEED
  * --------
  * The ids come from the hub's own previous harvest, found automatically: the
  * `harvest` activity directory is listed and the newest completed run wins.
  * `OutputHelper` names those directories `YYYYMMDD_HHMMSS-<hub>-<schema>`, so
  * the convention is stable and the timestamp sorts lexically. Nothing needs
  * configuring, and carry-forward is automatic -- each run's output is the next
  * run's seed, so ids discovered in one run are never lost in the next.
  *
  * `<hub>.harvest.seed` overrides that when the automatic answer is wrong: the
  * first run of a hub with no id-keyed harvest history, re-seeding from a
  * specific older harvest, or a hand-built id file during a backfill. It is not
  * meant to be edited between routine ingests.
  *
  * @param spark
  *   Spark session
  * @param shortName
  *   Provider short name
  * @param conf
  *   Configuration
  */
class PrimoRefreshHarvester(
    spark: SparkSession,
    shortName: String,
    conf: i3Conf
) extends ApiHarvester(shortName, conf)
    with SeedsFromPreviousHarvest {

  import PrimoIdDiscovery.{answeredDocs, messageOf, parseIdFile, recordIdOf, shout, totalOf}
  import PrimoRefreshHarvester._

  private val logger = LogManager.getLogger(this.getClass)

  private val hub = shortName.toUpperCase

  // LocalHarvester.close() flushes and closes the inherited Avro writer, and it
  // is the only thing that does: HarvestExecutor calls cleanUp() on both success
  // and failure, and cleanUp() only deletes the temp directory. So every exit
  // from harvest has to come through here. It cannot simply be called twice --
  // close() flushes first, and flushing an already-closed writer throws -- hence
  // the guard.
  //
  // The writer is also NOT thread-safe, so every write and the close go
  // through one monitor. Lookups are what take the time; writes are
  // microseconds, so serialising them costs nothing. Closing under the same
  // monitor means a write in progress finishes first and none starts after:
  // a worker that outlives a cancelled run is refused, not handed a closed file.
  private val writeLock = new Object
  private var writerClosed = false
  private def closeWriterOnce(): Unit = writeLock.synchronized {
    if (!writerClosed) {
      writerClosed = true
      close()
    }
  }

  private def write(record: ApiRecord): Unit = writeLock.synchronized {
    if (writerClosed)
      throw new IllegalStateException(s"The harvest ended before ${record.id} could be written")
    saveOutRecords(List(record))
  }

  def mimeType: GenericData.EnumSymbol = AVRO_MIME_JSON

  // ApiHarvester asks for these; nothing here pages by query parameter.
  override protected val queryParams: Map[String, String] = Map.empty

  /** Resolved lazily so a misconfigured hub fails inside `harvest`, where the
    * executor reports it, and not while the harvester is being constructed.
    */
  private lazy val settings: RefreshSettings = settingsFrom(shortName, conf)
  private lazy val tenant: PrimoTenant = settings.tenant

  /** The previous harvest, or the configured override. See THE SEED above.
    *
    * Accepted override values, and nothing else:
    *   - a harvest activity directory (read as Avro, using its `id` column)
    *   - a newline-delimited id file whose name ends in `.txt` or `.ids`
    *
    * The extension is the only signal -- a newline-delimited `.csv` or `.list`
    * would be handed to the Avro reader and fail obscurely.
    */
  private lazy val seedPath: String = conf.harvest.seed
    .map { configured =>
      logger.info(s"Seed overridden by $shortName.harvest.seed: $configured")
      configured
    }
    .orElse(previousHarvestIn(dataRoot))
    .getOrElse(
      throw new RuntimeException(
        s"No previous harvest found to seed from. Looked under " +
          s"${dataRoot.map(harvestDirFor).getOrElse("<no --output supplied>")}. " +
          s"The first run against a hub with no harvest history needs " +
          s"$shortName.harvest.seed pointed at one (an OriginalRecord.avro directory " +
          s"or a newline-delimited id file)."
      )
    )

  /** The hub's harvest activity directory under a data root. */
  private def harvestDirFor(root: String): String =
    if (root.endsWith("/")) s"$root$shortName/harvest" else s"$root/$shortName/harvest"

  /** Newest complete harvest under `root`, if there is one.
    *
    * Uses the Hadoop FileSystem API so a local path and an `s3a://` bucket are
    * handled identically -- `--output` can be either.
    */
  private def previousHarvestIn(root: Option[String]): Option[String] = root.flatMap { r =>
    val dir = harvestDirFor(r)
    Try {
      val path = new HPath(dir)
      val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
      if (!fs.exists(path)) Seq.empty
      else
        fs.listStatus(path)
          .filter(_.isDirectory)
          .map(_.getPath.getName)
          .toSeq
          // Skip incomplete Spark writes: a directory with _temporary and no
          // _SUCCESS is a crashed run, and seeding from one would silently
          // shrink the harvest.
          .filter(name => fs.exists(new HPath(s"$dir/$name/_SUCCESS")))
    } match {
      case Success(names) =>
        val chosen = newestHarvest(names, shortName)
        chosen match {
          case Some(name) => logger.info(s"Seeding from previous harvest: $dir/$name")
          case None       => logger.warn(s"No completed harvest found under $dir")
        }
        chosen.map(name => s"$dir/$name")
      case Failure(e) =>
        logger.warn(s"Could not list $dir (${messageOf(e)})")
        None
    }
  }

  override def harvest: DataFrame = try {
    val maxShortfall = settings.maxShortfall // resolves the settings, or fails here
    val previous = loadSeedIds(seedPath).distinct
    if (previous.isEmpty)
      throw new RuntimeException(s"Seed at $seedPath yielded no record ids; refusing to harvest nothing.")

    // Discovery first, so anything it finds is looked up in this same run.
    val known = previous.toSet
    val newIds = discoverAndLoadBanked().filterNot(known)
    val ids = previous ++ newIds
    val total = ids.size
    logger.info(
      s"Seed: ${Utils.formatNumber(previous.size.toLong)} id(s) from $seedPath, plus " +
        s"${Utils.formatNumber(newIds.size.toLong)} banked by discovery that it did not hold"
    )

    // A seed already too far short of what the hub publishes can only end in a
    // failed tally check, hours and a hundred thousand requests from now. One
    // request says so up front.
    tallyCheck(fetchPublishedTotal(), total.toLong, maxShortfall) match {
      case TallyShort(message) =>
        throw new RuntimeException(
          s"Not starting: even if every seeded id resolves, the harvest cannot reach the " +
            s"hub's published total. $message"
        )
      case _ => ()
    }

    // Settle how a record is asked for on this tenant before asking for a
    // hundred thousand of them. This is also where a refused egress shows up:
    // fail immediately rather than working through the whole seed against a
    // blocked endpoint -- this is a partner's production system.
    val forms = resolveLookup(ids)
    logger.info(s"Looking records up by ${forms.head.describe}")

    val found = new AtomicInteger(0)
    val aliased = new AtomicInteger(0)
    val gone = new AtomicInteger(0)
    val failed = new AtomicInteger(0)
    val byFallback = new AtomicInteger(0)
    val consecutiveForbidden = new AtomicInteger(0)
    val lastLogged = new AtomicLong(0)
    val deadIds = new ConcurrentLinkedQueue[String]()
    // Records written so far, by the id each reports for itself. Two seeded
    // ids can be the same record under two names; it is written and counted
    // once, or the tally would pass on a harvest that is a record short.
    val written = ConcurrentHashMap.newKeySet[String]()
    @volatile var routeLost: Option[String] = None

    val work = new ConcurrentLinkedQueue[String]()
    ids.foreach(work.add)

    val pool = Executors.newFixedThreadPool(settings.workers)

    // Retain the futures. ExecutorService.submit parks a task's exception in the
    // Future it returns; discarding that means a worker can die mid-record --
    // saveOutRecords hitting a full disk, an InterruptedException in the pacing
    // sleep -- and take the id it was holding with it. The other workers drain
    // the rest of the queue, so the run still "succeeds", just quietly short.
    // get() below re-raises it.
    val futures = (1 to settings.workers).map { _ =>
      pool.submit(new Runnable {
        override def run(): Unit = {
          var id = work.poll()
          while (id != null && routeLost.isEmpty) {
            lookup(forms, id) match {
              case Looked(Retrieved(doc), viaFallback) =>
                consecutiveForbidden.set(0)
                val self = recordIdOf(doc).getOrElse(id)
                if (written.add(self)) {
                  write(ApiRecord(id, compact(render(doc))))
                  found.incrementAndGet()
                  if (viaFallback) byFallback.incrementAndGet()
                } else {
                  aliased.incrementAndGet()
                  logger.warn(
                    s"$id is another name for $self, which is already held; not written a second time"
                  )
                }
              case Looked(Gone, _) =>
                consecutiveForbidden.set(0)
                deadIds.add(id)
                gone.incrementAndGet()
              case Looked(Forbidden(message), _) =>
                failed.incrementAndGet()
                if (consecutiveForbidden.incrementAndGet() >= RouteLostAfter)
                  routeLost = Some(message)
              case Looked(failure: Unresolved, _) =>
                consecutiveForbidden.set(0)
                failed.incrementAndGet()
                logger.warn(s"Lookup failed for $id: ${failure.message}")
            }
            val done = found.get() + aliased.get() + gone.get() + failed.get()
            if (done - lastLogged.get() >= LogEvery) {
              lastLogged.set(done.toLong)
              logger.info(
                s"Looked up ${Utils.formatNumber(done.toLong)} of ${Utils.formatNumber(total.toLong)} " +
                  s"(${Utils.formatNumber(found.get().toLong)} retrieved, " +
                  s"${Utils.formatNumber(gone.get().toLong)} gone, ${failed.get()} failed)"
              )
            }
            id = work.poll()
          }
        }
      })
    }
    pool.shutdown()
    try pool.awaitTermination(Long.MaxValue, TimeUnit.NANOSECONDS)
    catch {
      case e: InterruptedException =>
        // The `finally` below closes the writer, and a worker still mid-lookup
        // would then write to a closed file. Stop them, and wait until they
        // have stopped, before leaving.
        pool.shutdownNow()
        pool.awaitTermination(TimeoutSeconds * 2, TimeUnit.SECONDS)
        Thread.currentThread().interrupt()
        throw e
    }
    futures.foreach(_.get()) // re-raise anything a worker died on

    routeLost.foreach { message =>
      throw new RuntimeException(
        s"Aborted after $RouteLostAfter consecutive 403s -- our egress is no longer accepted " +
          s"($message). Stopped rather than continuing to call the partner's endpoint. " +
          s"Held ${Utils.formatNumber(found.get().toLong)} records."
      )
    }

    logger.info(
      s"Refresh complete: ${Utils.formatNumber(found.get().toLong)} retrieved, " +
        s"${Utils.formatNumber(gone.get().toLong)} gone, ${failed.get()} failed, " +
        s"of ${Utils.formatNumber(total.toLong)} seeded"
    )
    if (aliased.get() > 0)
      logger.warn(
        s"${aliased.get()} seeded id(s) were a second name for a record already held, and " +
          s"were not written again. They will not be in the next seed."
      )
    if (byFallback.get() > 0)
      logger.warn(
        s"${byFallback.get()} record(s) did not answer to ${forms.head.describe} and were found " +
          s"by another lookup form. The tenant indexes some of its ids differently."
      )

    // Only `Gone` establishes that an id is absent. A failed id is
    // indeterminate: it wrote no record, so it would vanish from the next
    // harvest's seed and never be asked about again -- a permanent, silent loss
    // from a transient error. Refuse to publish instead; re-running is cheap
    // next to losing records nobody would notice were missing.
    if (failed.get() > 0) {
      throw new RuntimeException(
        s"${failed.get()} seeded lookup(s) neither resolved nor reported absent. Publishing " +
          s"would drop them from the next seed permanently. Re-run the harvest; if this " +
          s"persists, the endpoint is failing for those specific ids and they need investigating."
      )
    }

    if (!deadIds.isEmpty) {
      val sample = deadIds.toArray.take(20).mkString(", ")
      logger.info(
        s"${deadIds.size} ids no longer resolve and are removal candidates. First: $sample"
      )
    }

    // A seed that mostly fails to resolve means something is wrong upstream, not
    // that the hub withdrew most of its collection. Refuse to publish that.
    val resolvedIds = found.get() + aliased.get()
    val resolved = resolvedIds.toDouble / total
    if (resolved < MinResolvedFraction)
      throw new RuntimeException(
        f"Only ${resolved * 100}%.1f%% of seeded ids resolved ($resolvedIds of $total). " +
          f"Expected at least ${MinResolvedFraction * 100}%.0f%%. Refusing to publish a " +
          f"harvest this far below the seed; investigate before re-running."
      )

    // Everything above measures the run against the SEED. This measures it
    // against what the hub says it publishes, which is the only check that can
    // see records that were never seeded and never discovered. Asked for last,
    // so the target is as close in time to the tally as it gets.
    tallyCheck(fetchPublishedTotal(), found.get().toLong, maxShortfall) match {
      case TallyMatches(message)    => logger.info(message)
      case TallyWithin(message)     => logger.warn(s"$hub TALLY GAP: $message")
      case TallyUnverified(message) => shout(logger, s"$hub TALLY NOT VERIFIED: $message")
      case TallyShort(message)      => throw new RuntimeException(message)
    }

    // Flush and close the Avro writer before Spark reads the file (issue #760).
    closeWriterOnce()
    spark.read.format("avro").load(tmpOutStr)
  } finally {
    // Every other way out of this method -- an empty seed, a refused route
    // probe, a worker exception re-raised from futures.get(), the
    // resolved-fraction floor, the tally check -- would otherwise leave the
    // writer open on a file that cleanUp() is about to delete.
    closeWriterOnce()
  }

  /** Runs a discovery pass, then returns every banked id.
    *
    * Never fatal. Discovery is additive: losing it costs new records, not the
    * refresh of everything already held, so a failure is reported loudly and
    * the harvest goes on with the ids on hand.
    *
    * The bank is read whatever the pass did. Ids banked by earlier runs are
    * on disk either way, and a pass that failed part-way has already written
    * what it reached.
    */
  private def discoverAndLoadBanked(): Seq[String] = {
    def failed(e: Throwable): Unit = shout(
      logger,
      s"$hub DISCOVERY FAILED: ${messageOf(e)}. The refresh goes ahead with the ids already " +
        s"banked, but records added since the last successful discovery run will be missing from it."
    )
    dataRoot match {
      case None =>
        shout(logger, s"$hub DISCOVERY NOT RUN: no --output root was supplied, so there is nowhere to read or bank ids.")
        Seq.empty
      case Some(root) =>
        Try(new PrimoIdDiscovery(shortName, conf, root)) match {
          case Failure(e) =>
            failed(e)
            Seq.empty
          case Success(discovery) =>
            Try(discovery.run()) match {
              case Success(result) =>
                if (!result.complete) shout(logger, s"$hub DISCOVERY INCOMPLETE: ${result.summary}")
              case Failure(e) => failed(e)
            }
            discovery.loadKnownIds(discovery.idFileNames()).toSeq.sorted
        }
    }
  }

  /** Looks one record up, falling back to the other lookup forms before
    * believing it is gone.
    *
    * `forms.head` is the form settled on for this run. An empty answer from it
    * means the record is gone -- or that this tenant keeps some of its ids in
    * a different index from the one the sample happened to hit. The second
    * cannot be told from the first by asking the same question again, so the
    * remaining forms are asked too. That costs requests only for ids that look
    * gone, and it means one wrong guess about the tenant cannot retire a whole
    * family of live records.
    */
  private def lookup(forms: Seq[LookupForm], recordId: String): Looked =
    asking(forms.head, recordId) match {
      case Gone    => afterFallbacks(forms.tail.iterator.map(form => asking(form, recordId)))
      case outcome => Looked(outcome)
    }

  /** One form's answer, looking further before settling for a [[Mismatch]].
    *
    * A mismatch is a full page of other records, with the one asked for
    * possibly behind it. One wider request usually settles it either way --
    * the record is there, or the page is no longer full and it is not -- and
    * it is only ever made for the rare id that needs it.
    */
  private def asking(form: LookupForm, recordId: String): LookupOutcome =
    retrying(form, recordId) match {
      case _: Mismatch if form.limit < WideLimit => retrying(form.copy(limit = WideLimit), recordId)
      case outcome                               => outcome
    }

  /** One form, with retries -- but only of failures a retry can fix. A 403 is
    * the route, and the wrong record coming back is the query; neither changes
    * on a second asking.
    */
  private def retrying(form: LookupForm, recordId: String): LookupOutcome = {
    var attempt = 0
    var last: LookupOutcome = LookupFailed("no attempt made")
    while (attempt < MaxRetries) {
      if (attempt > 0) Thread.sleep((RetryBackoffSeconds * attempt * 1000).toLong)
      last = singleLookup(form, recordId)
      last match {
        case _: LookupFailed => attempt += 1
        case settled         => return settled
      }
    }
    last
  }

  private def singleLookup(form: LookupForm, recordId: String): LookupOutcome = {
    val outcome = Try(readBody(lookupUrl(tenant, form, recordId))) match {
      case Success(body) =>
        Try(parse(body)) match {
          case Success(json) =>
            answeredDocs(json) match {
              case Some(docs) => selectRecord(docs, recordId, form)
              case None       => LookupFailed("the response said neither which records matched nor that none did")
            }
          case Failure(e) => LookupFailed(s"unparseable response: ${e.getMessage}")
        }
      case Failure(e) =>
        val message = messageOf(e)
        if (isForbidden(message)) Forbidden(message) else LookupFailed(message)
    }
    // Pace AFTER the body is read and the connection is closed. Sleeping with the
    // connection open and the body unread makes the server drop it, which surfaces
    // as connection resets that look like rate limiting and get "fixed" by
    // increasing the delay -- which makes it strictly worse.
    Thread.sleep((settings.restSeconds * 1000).toLong)
    outcome
  }

  /** The lookup forms for this run: the one to use first, then the fallbacks.
    *
    * A form pinned in config is used alone, after one request to check the
    * route. Otherwise [[LookupCandidates]] are tried against a sample of
    * seeded ids -- every form on one id before moving to the next, so a tenant
    * whose record-id index is empty costs two requests to recognise and not
    * ten -- and the first to return the very record asked for goes first. A
    * form is judged only by a positive answer: returning nothing is what a
    * withdrawn record and an index that does not hold the id both look like.
    */
  private def resolveLookup(ids: Seq[String]): Seq[LookupForm] = {
    def answers(form: LookupForm, id: String): Boolean =
      singleLookup(form, id) match {
        case Forbidden(message) =>
          throw new RuntimeException(
            s"A lookup was refused ($message). The endpoint only accepts allowlisted egress IPs -- " +
              s"check which address this host is leaving from. Verify with: curl -s https://checkip.amazonaws.com"
          )
        case _: Retrieved => true
        case _            => false
      }
    settings.lookup match {
      case Some(pinned) =>
        answers(pinned, ids.head)
        Seq(pinned)
      case None =>
        val sample = sampleIds(ids)
        // Judge every form strictly while choosing: here the record has to
        // come back under the id it was asked for.
        val strict = LookupCandidates.map(_.copy(idIndex = false))
        val chosen = sample.iterator
          .flatMap(id => strict.indices.iterator.filter(i => answers(strict(i), id)).take(1))
          .take(1)
          .toSeq
          .headOption
          .getOrElse(
            throw new RuntimeException(
              s"None of the known lookup forms returned any of ${sample.size} sampled seed ids " +
                s"(${LookupCandidates.map(_.describe).mkString("; ")}). Either the seed is not this " +
                s"view's record ids, or the tenant needs a form not listed here -- find one that " +
                s"returns a known record and set $shortName.harvest.lookup.query."
            )
          )
        LookupCandidates(chosen) +: LookupCandidates.patch(chosen, Nil, 1)
    }
  }

  /** Asks the hub how many records its base query holds right now.
    *
    * One record is requested; only `info.total` is read. Retried like a lookup,
    * because a single blip here should not decide whether a multi-hour harvest
    * was verified. `None` means the figure could not be had, not that it is zero.
    */
  private def fetchPublishedTotal(): Option[Long] = {
    var attempt = 0
    var total: Option[Long] = None
    while (total.isEmpty && attempt < MaxRetries) {
      if (attempt > 0) Thread.sleep((RetryBackoffSeconds * attempt * 1000).toLong)
      Try(parse(readBody(publishedTotalUrl(tenant)))) match {
        case Success(json) =>
          total = totalOf(json).map(_.toLong)
          if (total.isEmpty) logger.warn("Published-total response carried no usable info.total")
        case Failure(e) =>
          logger.warn(s"Published-total request failed (${messageOf(e)})")
      }
      attempt += 1
    }
    total
  }

  /** One GET, no hidden retries: see [[PrimoIdDiscovery.readBody]]. Retries
    * belong to [[retrying]], which knows which failures are worth one.
    */
  private def readBody(url: URL): String =
    PrimoIdDiscovery.readBody(url, TimeoutSeconds)

  /** Reads the seed ids, from an Avro harvest directory or a text file.
    *
    * Text seeds are recognised by a `.txt` or `.ids` extension only; see the
    * seed contract on `seedPath`.
    *
    * Both go through the Hadoop FileSystem API so a local path and an `s3a://`
    * or `s3://` URI behave identically -- a bootstrap id list belongs somewhere
    * durable, not on whichever box happens to be running the harvest.
    */
  private def loadSeedIds(path: String): Seq[String] =
    if (path.endsWith(".txt") || path.endsWith(".ids")) {
      val hPath = new HPath(path)
      val fs = hPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
      Using.resource(Source.fromInputStream(fs.open(hPath)))(src =>
        parseIdFile(src.getLines())
      )
    } else {
      spark.read
        .format("avro")
        .load(path)
        .select("id")
        .distinct()
        .collect()
        .flatMap(row => Option(row.getString(0)))
        .filter(_.nonEmpty)
        .toSeq
    }
}

object PrimoRefreshHarvester {

  val IdPlaceholder = "{id}"

  /** One way of asking a tenant for a single record.
    *
    * @param query      search clause with `{id}` where the id goes
    * @param digitsOnly drop everything before the id's first digit, for a
    *                   tenant that indexes `alma991014112361805566` under its
    *                   bare number
    * @param limit      rows to ask for. 1 for a record-id index; more for a
    *                   keyword search, which can match other records too
    * @param idIndex    the query addresses the tenant's record-id index, so
    *                   whatever one row it returns IS the record -- even if
    *                   that record reports a different `recordid` of its own
    */
  case class LookupForm(
      query: String,
      digitsOnly: Boolean = false,
      limit: Int = 1,
      idIndex: Boolean = false
  ) {
    def term(recordId: String): String =
      if (!digitsOnly) recordId
      else Option(recordId.dropWhile(!_.isDigit)).filter(_.nonEmpty).getOrElse(recordId)

    def describe: String = query + (if (digitsOnly) " (bare number)" else "")
  }

  /** The lookup forms tried when a hub does not pin one.
    *
    * Tenants index record ids differently, and nothing in a tenant's
    * configuration says how. On some, Primo's record-id index answers and
    * returns exactly the record; on others it returns nothing at all, and only
    * a keyword search on the id's bare number finds the record. So each run
    * tries these against ids it already holds, leads with the first that
    * returns the record asked for, and keeps the rest as fallbacks.
    *
    * Seen so far: Getty answers the first form, Mississippi only the second.
    */
  val LookupCandidates: Seq[LookupForm] = Seq(
    LookupForm("rid,exact,{id}", idIndex = true),
    LookupForm("any,contains,{id}", digitsOnly = true, limit = 10),
    LookupForm("any,contains,{id}", limit = 10)
  )

  /** Seed ids sampled to find a working lookup form. Spread across the seed so
    * that one withdrawn batch cannot make every form look broken.
    */
  val LookupSampleSize = 10

  def sampleIds(ids: Seq[String], n: Int = LookupSampleSize): Seq[String] =
    if (ids.size <= n) ids
    else (0 until n).map(i => ids((i.toLong * (ids.size - 1) / (n - 1)).toInt)).distinct

  val DefaultWorkers = 6
  val DefaultRestSeconds = 0.5
  val MaxRetries = 4
  val RetryBackoffSeconds = 15.0
  val TimeoutSeconds = 90L
  val LogEvery = 5000

  /** Rows asked for when a keyword lookup's first page was full of other
    * records: one page of the size every tenant seen so far accepts.
    */
  val WideLimit: Int = PrimoIdDiscovery.DefaultPageLimit

  /** Consecutive 403s that mean the route is gone rather than one bad query. */
  val RouteLostAfter = 3

  /** Below this share of the seed resolving, refuse to publish the harvest. */
  val MinResolvedFraction = 0.5

  /** Largest share of the hub's published total the harvest may fall short by
    * and still publish, unless `harvest.lookup.maxShortfall` says otherwise.
    *
    * Not zero, for two reasons. The total is read after hours of lookups, so the
    * collection can move underneath the run. And `info.total` counts result
    * rows, not distinct records: Primo can list one record on several rows, so
    * the total can overstate what there is to hold. Gaps observed in practice
    * are under 0.2%, so half a percent is outside normal and still well short
    * of a silent collapse.
    */
  val DefaultMaxShortfall = 0.005

  /** A hub's settings for this harvester.
    *
    * @param tenant       the view, key and base query, shared with discovery
    * @param lookup       how one record is asked for, if the hub pins it
    *                     (`harvest.lookup.query` / `digitsOnly` / `limit`).
    *                     Normally unset: the form is found at run time, see
    *                     [[LookupCandidates]]
    * @param workers      concurrent lookups (`harvest.lookup.workers`)
    * @param restSeconds  pause after each request, per worker (`harvest.sleep`)
    * @param maxShortfall tally tolerance (`harvest.lookup.maxShortfall`)
    */
  case class RefreshSettings(
      tenant: PrimoTenant,
      lookup: Option[LookupForm] = None,
      workers: Int = DefaultWorkers,
      restSeconds: Double = DefaultRestSeconds,
      maxShortfall: Double = DefaultMaxShortfall
  )

  /** Resolves a hub's settings, failing on anything that cannot be defaulted. */
  def settingsFrom(shortName: String, conf: i3Conf): RefreshSettings = {
    val h = conf.harvest
    def fail(message: String) = throw new RuntimeException(s"$shortName: $message")
    def number[A](raw: Option[String], key: String, default: A)(read: String => A): A =
      PrimoIdDiscovery.number(shortName, raw, key, default)(read)

    val limit = number(h.lookup.limit, "lookup.limit", 1)(_.toInt)
    if (limit < 1) fail(s"harvest.lookup.limit must be at least 1 (got $limit)")
    val lookup = h.lookup.query.map(_.trim).filter(_.nonEmpty) match {
      case Some(query) =>
        if (!query.contains(IdPlaceholder))
          fail(s"harvest.lookup.query must contain $IdPlaceholder (got '$query')")
        Some(LookupForm(query, digitsOnly = PrimoIdDiscovery.isOn(h.lookup.digitsOnly), limit = limit))
      case None =>
        // These only describe a pinned query. Alone they would be silently
        // ignored while the harvester picked its own form.
        if (Seq(h.lookup.digitsOnly, h.lookup.limit).flatten.exists(_.trim.nonEmpty))
          fail("harvest.lookup.digitsOnly and harvest.lookup.limit need harvest.lookup.query set as well")
        None
    }

    val settings = RefreshSettings(
      tenant = PrimoTenant.from(shortName, conf),
      lookup = lookup,
      workers = number(h.lookup.workers, "lookup.workers", DefaultWorkers)(_.toInt),
      restSeconds = number(h.sleep, "sleep", DefaultRestSeconds)(_.toDouble),
      maxShortfall = number(h.lookup.maxShortfall, "lookup.maxShortfall", DefaultMaxShortfall)(_.toDouble)
    )
    if (settings.workers < 1) fail(s"harvest.lookup.workers must be at least 1 (got ${settings.workers})")
    // Compared this way round so NaN fails too: every comparison with it is false.
    if (!(settings.restSeconds >= 0) || settings.restSeconds.isInfinite)
      fail(s"harvest.sleep must be a finite number of seconds, zero or more (got ${settings.restSeconds})")
    if (!(settings.maxShortfall >= 0 && settings.maxShortfall < 1))
      fail(s"harvest.lookup.maxShortfall must be a fraction in [0, 1) (got ${settings.maxShortfall})")
    settings
  }

  /** Picks the newest harvest activity directory from a listing.
    *
    * [[dpla.ingestion3.dataStorage.OutputHelper]] names them
    * `YYYYMMDD_HHMMSS-<hub>-OriginalRecord.avro`. That timestamp is fixed-width
    * and zero-padded, so lexical order is chronological order and no parsing is
    * needed to rank them. Names that do not match are ignored rather than
    * guessed at -- anything else in the directory is not a harvest.
    */
  def newestHarvest(names: Seq[String], shortName: String): Option[String] = {
    val pattern = ("""^\d{8}_\d{6}-""" + java.util.regex.Pattern.quote(shortName) +
      """-OriginalRecord\.avro$""").r
    Option(names).getOrElse(Seq.empty).filter(n => pattern.pattern.matcher(n).matches()) match {
      case Nil     => None
      case matches => Some(matches.max)
    }
  }

  sealed trait TallyOutcome { def message: String }

  /** Harvested at least as many records as the hub reports. */
  case class TallyMatches(message: String) extends TallyOutcome

  /** Short of the hub's total, but inside the tolerance. */
  case class TallyWithin(message: String) extends TallyOutcome

  /** Short of the hub's total by more than the tolerance. */
  case class TallyShort(message: String) extends TallyOutcome

  /** The hub's total could not be obtained, so nothing was compared. */
  case class TallyUnverified(message: String) extends TallyOutcome

  /** Compares the harvest's record count against the hub's published total.
    *
    * Only a shortfall can fail: holding more than the total is what a
    * collection that shrank during the run looks like, and the records are
    * real. An unobtainable or non-positive total is reported as unverified
    * rather than treated as a failure -- the lookups themselves succeeded, and
    * discarding them because one count request did not is the worse outcome.
    */
  def tallyCheck(
      published: Option[Long],
      harvested: Long,
      maxShortfall: Double = DefaultMaxShortfall
  ): TallyOutcome = published match {
    case None =>
      TallyUnverified(
        s"the published total could not be read, so the ${Utils.formatNumber(harvested)} " +
          s"harvested records were not compared against it. The harvest stands, but its " +
          s"completeness is unconfirmed."
      )
    case Some(total) if total <= 0 =>
      TallyUnverified(
        s"the hub reported a published total of $total, which is not a usable target. The " +
          s"${Utils.formatNumber(harvested)} harvested records were not compared against it."
      )
    case Some(total) =>
      val shortfall = total - harvested
      val counts =
        s"harvested ${Utils.formatNumber(harvested)} of ${Utils.formatNumber(total)} published"
      if (shortfall <= 0) TallyMatches(s"Tally check: $counts.")
      else {
        val fraction = shortfall.toDouble / total
        val gap = f"${Utils.formatNumber(shortfall)} short (${fraction * 100}%.3f%%)"
        if (fraction <= maxShortfall)
          TallyWithin(
            f"$counts, $gap. Within the ${maxShortfall * 100}%.1f%% tolerance, so " +
              f"the harvest stands."
          )
        else
          TallyShort(
            f"Tally check failed: $counts, $gap. Tolerance is ${maxShortfall * 100}%.1f%%. " +
              f"The hub publishes records this harvest does not hold -- ids that were " +
              f"never seeded and that discovery did not find. Refusing to publish; the " +
              f"missing ids need finding and adding to the seed."
          )
      }
  }

  /** What one lookup form said about one record id. */
  sealed trait LookupOutcome
  case class Retrieved(doc: JValue) extends LookupOutcome
  case object Gone extends LookupOutcome
  case class Forbidden(message: String) extends LookupOutcome

  /** Neither found nor known to be gone. Blocks publishing. */
  sealed trait Unresolved extends LookupOutcome { def message: String }

  /** The request failed. Worth asking again. */
  case class LookupFailed(message: String) extends Unresolved

  /** The request worked and returned other records. Asking again changes
    * nothing; the query is wrong for this id.
    */
  case class Mismatch(message: String) extends Unresolved

  /** The request worked and a row it returned carries no record id, so it
    * cannot be told whether that row is the record asked for. Asking again
    * returns the same row.
    */
  case class Unidentified(message: String) extends Unresolved

  /** A record's final outcome, and whether a fallback form produced it. */
  case class Looked(outcome: LookupOutcome, viaFallback: Boolean = false)

  /** Single-record lookup URL. No offset applies to it, so the tenant's paging
    * cap is irrelevant.
    *
    * The id clause takes over `q`, so the hub's base query is restated as
    * facets when the hub has that form. Without it a lookup answers "does this
    * record exist in the view", not "is it still published to DPLA": records
    * dropped from a hub's DPLA facet have been seen to go on resolving by id,
    * and were carried forward indefinitely.
    */
  def lookupUrl(tenant: PrimoTenant, form: LookupForm, recordId: String): URL =
    tenant.searchUrl(
      q = form.query.replace(IdPlaceholder, form.term(recordId)),
      facets = tenant.baseFacets,
      offset = 0,
      limit = form.limit
    )

  /** URL for the hub's whole published set, asking for one record. Used only
    * for its `info.total`.
    */
  def publishedTotalUrl(tenant: PrimoTenant): URL =
    tenant.searchUrl(tenant.baseQuery, Seq.empty, offset = 0, limit = 1)

  /** What to conclude about an id the leading form did not find, from what
    * the fallback forms said in turn.
    *
    * A fallback that returns the record settles it. Otherwise the id is gone
    * only if no fallback was cut short: one that failed after its retries, or
    * was refused, never answered, and the record may be exactly where it
    * would have looked. That is reported as the failure it is, which blocks
    * publishing, so a transient error cannot retire a live record.
    *
    * A [[Mismatch]] from a fallback does not block. It means a keyword search
    * returned a full page of other records, even when asked for [[WideLimit]]
    * of them -- what one finds for a withdrawn id whose digits are common. The form proven on this tenant has already
    * said the record is absent; holding the harvest for every such id would
    * fail it on each run, with nothing to retry.
    *
    * Lazy: nothing after the form that finds the record is asked.
    */
  def afterFallbacks(fallbacks: Iterator[LookupOutcome]): Looked = {
    var cutShort: Option[LookupOutcome] = None
    while (fallbacks.hasNext) fallbacks.next() match {
      case found: Retrieved   => return Looked(found, viaFallback = true)
      case Gone | _: Mismatch => ()
      case other              => cutShort = cutShort.orElse(Some(other))
    }
    Looked(cutShort.getOrElse(Gone))
  }

  /** Decides what a lookup response says about one record id.
    *
    * No documents at all means this form does not find the record.
    *
    * A form that addresses the tenant's record-id index returns the record
    * and nothing else, so its one row is taken as it comes. Its own `recordid`
    * is deliberately not compared: records exist that are found by one id and
    * report another, and refusing them would fail every harvest over a quirk
    * in a single record.
    *
    * Any other form is a keyword search, which can match records that merely
    * mention the id. There the record is taken only if its `recordid` is the
    * id that was asked for. What it means when none is depends on whether the
    * whole result was seen. Fewer rows than were asked for is every match
    * there is, and if each of them names itself as some other record, the one
    * asked for is not among them: gone, as far as this form can tell. A row
    * that carries no id at all proves nothing either way: it is
    * [[Unidentified]], which blocks publishing. A full page may have more behind it, so the record may be beyond
    * the rows requested: that is a [[Mismatch]], and calling it gone could
    * drop a live record from every future seed.
    */
  def selectRecord(docs: Seq[JValue], recordId: String, form: LookupForm): LookupOutcome =
    docs.find(doc => PrimoIdDiscovery.recordIdOf(doc).contains(recordId)) match {
      case Some(doc)            => Retrieved(doc)
      case None if docs.isEmpty => Gone
      // Before anything is taken on trust, the record-id index included: a
      // row with no id would be written under the id asked for and counted.
      case None if docs.exists(PrimoIdDiscovery.recordIdOf(_).isEmpty) =>
        Unidentified(s"${form.describe} returned a row with no record id, which could be this record")
      case None if form.idIndex           => Retrieved(docs.head)
      case None if docs.size < form.limit => Gone
      case None =>
        val got = docs.flatMap(PrimoIdDiscovery.recordIdOf).take(3).mkString(", ")
        Mismatch(
          s"${form.describe} returned ${docs.size} record(s), a full page, none with this id " +
            s"(got: $got). Either it does not select by record id on this tenant, or the record " +
            s"is beyond the ${form.limit} row(s) requested."
        )
    }

  /** The status line of a failed request as
    * [[dpla.ingestion3.utils.HttpUtils.execute]] reports it: the URL, then
    * `Code: <status>`, then `Message: <body>`.
    */
  private val ReportedStatus = """(?m)^Code: (\d{3})\b""".r

  /** True when an error looks like our egress being refused.
    *
    * Judged by the HTTP status when the error carries one, and by nothing
    * else: the same message holds the request URL and the response body, and
    * a record id or an error page that happens to say "forbidden" is not a
    * refusal. Only an error with no status at all -- one raised before any
    * response -- is read for the words.
    *
    * The gateway also returns 403 for offset overruns, which is a property of
    * the query and not of our egress. Single-record lookups never set an
    * offset past 0, so a 403 here really is the route.
    */
  def isForbidden(message: String): Boolean = {
    val m = Option(message).getOrElse("")
    ReportedStatus.findFirstMatchIn(m) match {
      case Some(status) => status.group(1) == "403"
      case None =>
        val text = m.toLowerCase
        text.contains("forbidden") || text.contains("not allowed")
    }
  }
}
