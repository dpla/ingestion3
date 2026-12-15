package dpla.ingestion3.harvesters.api

import dpla.ingestion3.confs.i3Conf
import dpla.ingestion3.harvesters.{HarvestTally, SeedsFromPreviousHarvest}
import dpla.ingestion3.model.AVRO_MIME_JSON
import dpla.ingestion3.utils.Utils
import org.apache.avro.generic.GenericData
import org.apache.hadoop.fs.{Path => HPath}
import org.apache.logging.log4j.LogManager
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s.JsonAST.{JArray, JString, JValue}
import org.json4s.jackson.JsonMethods.{compact, parse, render}

import java.net.URL
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.{LocalDate, LocalDateTime}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, Executors, TimeUnit}
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

/** Harvests a Primo hub in three steps: slice, look up, compare.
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
  * It is one harvester for every Primo hub. A hub's view and base query are
  * configuration (see [[PrimoRefreshHarvester.RefreshSettings]]). What else a
  * tenant differs on -- how a single record is asked for, how deep a query may
  * page, whether its set can be sliced at all -- is not assumed from config or
  * from the hub's name: it is established against the tenant at the start of
  * each run. Moving a hub onto this path is a profile line and two lines of
  * i3.conf.
  *
  * STEP 1: SLICE
  * -------------
  * [[PrimoSlicePass]] cuts the hub's published set into slices one query can
  * page -- by creation date, then by title prefix -- and every record on every
  * page is written. A page is one request for many records, so this is where
  * most of a harvest's records come from on a tenant that can be sliced, at
  * roughly a tenth of the requests a lookup each would take. It also reads
  * what the hub publishes today, so it finds records we have never held.
  *
  * [[PrimoIdDiscovery]] runs after it, in the same step: the tenant's `newrecords` facet,
  * asked for everything added inside its window (90 days at most), with the
  * ids banked under `<hub>/discovery/`. That also runs weekly on its own
  * schedule (`scripts/discover.sh`, GitHub Actions); `harvest.discovery.enabled`
  * only opts a hub into the weekly job.
  *
  * Not every tenant can be sliced. One that cannot is recognised from its own
  * counts, in about 40 requests, and the step reads nothing; no hub needs
  * configuring for that. `harvest.slice.enabled = false` is an override that
  * forces lookups alone, for a tenant whose slicing misbehaves in a way its
  * counts do not show. Either way the harvest goes on to step 2 with every
  * id it holds.
  *
  * STEP 2: LOOK UP
  * ---------------
  * A single record is retrievable by id, and no offset applies to a
  * one-record result. Every id we hold that step 1 did not return is looked
  * up: the previous harvest's ids, the ids banked by discovery, and the ids
  * that records read so far name as merged with them.
  *
  * That last group is why slicing alone is not enough. A tenant that merges
  * records it considers duplicates lists one record per group in search
  * results, so the others are never on any page. On MWDL that was 7% of one
  * source. The listed record names them, and a lookup returns each.
  *
  * A lookup also settles what slicing cannot: an id that step 1 did not
  * return is either a record slicing could not reach or one the hub has
  * withdrawn.
  *
  * NOT FOUND IS NOT FORGOTTEN
  * --------------------------
  * An id that returns no document writes no record, so it is not in the next
  * seed. It is not let go on that one answer, which is also what a live
  * record looks like on a day Primo's index is wrong about it. Ids not found
  * are kept in `<hub>/discovery/_NOT_FOUND.tsv`, with how many harvests in a
  * row each has been missing from, and asked for again by every later
  * harvest until found. Nothing is retired automatically. An id comes off
  * the list when a harvest starts with it in its seed, or when it proves to
  * be a second name for a record held under another id. A harvest that
  * cannot save the list fails.
  *
  * In the same way, every id slicing reads that is held nowhere else is
  * banked under `<hub>/discovery/` as it finishes, so a run that fails after
  * step 1 does not lose what step 1 found.
  *
  * STEP 3: COMPARE
  * ---------------
  * The record count is compared with the tenant's own `info.total` for the
  * hub's base query, counting a group of merged records once as the hub
  * does. A shortfall beyond the configured tolerance fails the harvest. This is the one check measured against the source rather than
  * against ids we hold.
  *
  * WHAT THIS STILL DOES NOT GUARANTEE
  * ----------------------------------
  *   - `info.total` counts what search lists. Where records are merged it
  *     counts groups, so it is an undercount and passing it says nothing about
  *     the merged records. A merged record that we have never held, and that
  *     no record we read names, is missed without any check noticing.
  *   - On a tenant that cannot be sliced, a record enters only through the
  *     seed or `newrecords`. `newrecords` tops out at 90 days and only flags
  *     records that are NEW TO PRIMO: one that already existed and was later
  *     added to the set a hub publishes to DPLA is never discovered. (Seen in
  *     November 2026: 65 long-standing Getty records had entered its DPLA
  *     facet without ever being flagged.) There the tally is what notices.
  *   - A slice that could not be read in full is reported
  *     (`<HUB> SLICING INCOMPLETE`) and does not fail the harvest.
  *
  * THE REQUEST ALLOWANCE
  * ---------------------
  * Ex Libris counts every request against a daily allowance that belongs to
  * the hub's whole institution: see [[PrimoQuota]]. The harvest stops itself
  * while `harvest.quota.reserve` requests are still left, so that it cannot
  * be the reason a library's own systems are refused until midnight GMT.
  * Every request it makes is behind that guard, discovery's included. The
  * guard goes by what the last response reported, so the requests already on
  * their way when it trips still go: up to one per worker.
  *
  * THE SEED
  * --------
  * The ids come from the hub's own previous harvest, found automatically: the
  * `harvest` activity directory is listed and the newest completed run wins.
  * `OutputHelper` names those directories `YYYYMMDD_HHMMSS-<hub>-<schema>`, so
  * the convention is stable and the timestamp sorts lexically. Nothing needs
  * configuring, and carry-forward is automatic -- each run's output is the next
  * run's seed, so ids found in one run are never lost in the next.
  *
  * A hub whose set can be sliced needs no seed for its first run. One that
  * cannot does: `<hub>.harvest.seed` supplies it, and also overrides the
  * automatic answer when that is wrong -- re-seeding from a specific older
  * harvest, or a hand-built id file during a backfill. It is not meant to be
  * edited between routine ingests.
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

  import PrimoIdDiscovery.{answeredDocs, baseTotalOf, messageOf, parseIdFile, recordIdOf, searchGaveUp, shout, totalOf}
  import scala.jdk.CollectionConverters._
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
  // How the run compared with the hub's published total, for the manifest.
  // Set once, when the total is read at the end of the run.
  @volatile private var tallyNotes: Map[String, String] = Map.empty
  override def manifestNotes: Map[String, String] = tallyNotes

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
  // For a hub with no base query the first use asks the tenant which
  // whole-view query it answers: see `PrimoTenant.settled`.
  private lazy val tenant: PrimoTenant =
    settings.tenant.settled(shortName, searchOnce, message => logger.warn(message))

  /** The previous harvest, or the configured override, if there is either.
    * See THE SEED above.
    *
    * Accepted override values, and nothing else:
    *   - a harvest activity directory (read as Avro, using its `id` column)
    *   - a newline-delimited id file whose name ends in `.txt` or `.ids`
    *
    * The extension is the only signal -- a newline-delimited `.csv` or `.list`
    * would be handed to the Avro reader and fail obscurely.
    */
  private lazy val seedPath: Option[String] = conf.harvest.seed
    .map { configured =>
      logger.info(s"Seed overridden by $shortName.harvest.seed: $configured")
      configured
    }
    .orElse(previousHarvestIn(dataRoot))

  /** The data root, when it is a directory on this machine. The bank of ids,
    * the not-found list and discovery's files live under it, and none of them
    * can be kept under a remote `--output`.
    */
  private lazy val localRoot: Option[String] = dataRoot.filterNot(PrimoIdDiscovery.isRemote)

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
    val seed = seedPath.map { path =>
      val ids = loadSeedIds(path)
      if (ids.isEmpty)
        throw new RuntimeException(s"Seed at $path yielded no record ids; refusing to harvest nothing.")
      ids
    }.getOrElse(Seq.empty)

    // Asked before any other request: slicing, discovery and the tally all
    // stand on the hub's base query. See `PrimoIdDiscovery.EmptySetMessage`.
    if (fetchPublishedTotal().contains(0L)) throw new BaseQueryUnanswered

    // Records written so far, by the id each reports for itself. A record can
    // be read by several slices, and two seeded ids can be the same record
    // under two names; it is written and counted once, or the tally would
    // pass on a harvest that is a record short.
    val written = ConcurrentHashMap.newKeySet[String]()
    // Ids named by a record that was read as merged with it. Search lists one
    // record of such a group, so these are found only by being named.
    val members = ConcurrentHashMap.newKeySet[String]()
    // What the hub's published total counts: a record that is merged with
    // others is listed once for all of them. Counting records against that
    // total would let a merged record nobody listed make up for a listed one
    // that was missed. So what each record named is kept, as it was last
    // read, and the groups are counted from that: see `listingCount`.
    val named = new ConcurrentHashMap[String, Seq[String]]()
    def countListed(): Long = listingCount(named.asScala)
    def keep(id: String, doc: JValue): Boolean = {
      val self = recordIdOf(doc).getOrElse(id)
      val merged = dedupMembersOf(doc, self)
      merged.foreach(members.add)
      named.put(self, merged)
      val fresh = written.add(self)
      if (fresh) write(ApiRecord(id, compact(render(doc))))
      fresh
    }

    val bank = localRoot.map(Paths.get(_, shortName, PrimoIdDiscovery.DiscoveryDirName))
    if (bank.isEmpty)
      shout(
        logger,
        s"$hub NO LOCAL DATA ROOT (--output ${dataRoot.getOrElse("not given")}): discovery is not run, ids " +
          s"found by slicing are not banked, and ids this harvest does not find are not kept to ask for again."
      )
    val seeded = seed.toSet
    // Ids that earlier harvests asked for and did not find. See NOT FOUND IS
    // NOT FORGOTTEN in the class comment. One that is in the seed has been
    // found since, by a harvest that stood, and is done with.
    val missing = bank.map(readMissing).getOrElse(Map.empty).filterNot { case (id, _) => seeded(id) }

    // STEP 1: read what the hub publishes today, a page at a time.
    val cap = Option.when(settings.slice)(measuredCap())
    val sliced =
      try cap.map(slicePass(_, (id, doc) => keep(id, doc)))
      // Whatever stops this run later -- or stopped the pass itself -- the ids
      // it read are banked, so the next run holds them without having to find
      // them again.
      finally bankSliced(bank, written, seeded)
    if (cap.isEmpty)
      logger.info(s"Slicing is switched off for $shortName (harvest.slice.enabled); every record will be looked up by id")
    val bySlicing = written.size
    // Then `newrecords`: one more query that returns many ids at once.
    val banked = discoverAndLoadBanked(cap)

    if (seed.isEmpty && !sliced.exists(_.supported))
      throw new RuntimeException(
        s"No previous harvest found to seed from, and this hub's set could not be sliced. Looked under " +
          s"${dataRoot.map(harvestDirFor).getOrElse("<no --output supplied>")}. " +
          s"The first run against such a hub needs $shortName.harvest.seed pointed at an " +
          s"OriginalRecord.avro directory or a newline-delimited id file."
      )

    // STEP 2: look up every id we hold that step 1 did not return. Either
    // slicing could not reach it or the hub has withdrawn it, and only asking
    // tells the two apart.
    val again = missing.keys.toSeq.sorted
    val queue = lookupQueue(seed ++ banked ++ members.asScala.toSeq.sorted ++ again, written)
    logger.info(
      s"Slicing read ${Utils.formatNumber(bySlicing.toLong)} record(s). Of " +
        s"${Utils.formatNumber(seed.size.toLong)} seeded id(s), ${Utils.formatNumber(banked.size.toLong)} banked by " +
        s"discovery, ${Utils.formatNumber(members.size.toLong)} named as merged and " +
        s"${again.size} not found by an earlier harvest, " +
        s"${Utils.formatNumber(queue.size.toLong)} are still to look up"
    )

    // Said up front, and not acted on: the hub's total is read again at the
    // end, and it can fall while the lookups run. Only that reading decides.
    // An id named as merged belongs to a group that is already counted.
    val unlisted = queue.count(id => !members.contains(id))
    tallyCheck(fetchPublishedTotal(), countListed() + unlisted, maxShortfall) match {
      case _: TallyUnanswered => throw new BaseQueryUnanswered
      case TallyShort(message) =>
        logger.warn(
          s"Even if every id still held resolves, the harvest looks unable to reach the hub's " +
            s"published total as it stands now. $message"
        )
      case _ => ()
    }

    val tally = new LookupTally
    if (queue.nonEmpty) {
      // Settle how a record is asked for on this tenant before asking for
      // thousands of them, on ids known to be live where slicing found some.
      // This is also where a refused egress shows up: fail immediately rather
      // than working through the whole queue against a blocked endpoint --
      // this is a partner's production system.
      val forms = resolveLookup(if (written.isEmpty) queue else written.asScala.take(LookupSampleSize * 100).toSeq)
      logger.info(s"Looking records up by ${forms.head.describe}")

      // A record that is looked up can name merged records of its own, so the
      // queue is worked in rounds until a round names nothing new.
      val asked = scala.collection.mutable.Set.empty[String]
      var round = queue
      var rounds = 0
      while (round.nonEmpty && rounds < MaxLookupRounds) {
        lookupAll(forms, round, tally, keep)
        asked ++= round
        round = lookupQueue(members.asScala.toSeq.sorted, written).filterNot(asked)
        rounds += 1
      }
      if (round.nonEmpty)
        shout(
          logger,
          s"$hub MERGED RECORDS NOT FOLLOWED: ${round.size} id(s) named by looked-up records were still " +
            s"unread after $MaxLookupRounds rounds and were left."
        )

      tally.routeLost.foreach { message =>
        throw new RuntimeException(
          s"Aborted after $RouteLostAfter consecutive 403s -- our egress is no longer accepted " +
            s"($message). Stopped rather than continuing to call the partner's endpoint. " +
            s"Held ${Utils.formatNumber(written.size.toLong)} records."
        )
      }

      if (tally.byFallback.get() > 0)
        logger.warn(
          s"${tally.byFallback.get()} record(s) did not answer to ${forms.head.describe} and were found " +
            s"by another lookup form. The tenant indexes some of its ids differently."
        )
    }

    logger.info(
      s"Harvest read ${Utils.formatNumber(written.size.toLong)} record(s): " +
        s"${Utils.formatNumber(bySlicing.toLong)} by slicing, " +
        s"${Utils.formatNumber(tally.found.get().toLong)} by lookup " +
        s"(${Utils.formatNumber(tally.deadIds.size.toLong)} looked up and not found, ${tally.failed.get()} failed)"
    )
    if (!tally.aliases.isEmpty)
      logger.warn(
        s"${tally.aliases.size} id(s) looked up were a second name for a record already held, and " +
          s"were not written again. They will not be in the next seed."
      )

    // Only `Gone` establishes that an id is absent. A failed id is
    // indeterminate: it wrote no record, so it would vanish from the next
    // harvest's seed and never be asked about again -- a permanent, silent loss
    // from a transient error. Refuse to publish instead; re-running is cheap
    // next to losing records nobody would notice were missing.
    if (tally.failed.get() > 0) {
      throw new RuntimeException(
        s"${tally.failed.get()} lookup(s) neither resolved nor reported absent. Publishing " +
          s"would drop them from the next seed permanently. Re-run the harvest; if this " +
          s"persists, the endpoint is failing for those specific ids and they need investigating."
      )
    }

    if (!tally.deadIds.isEmpty) {
      val sample = tally.deadIds.asScala.take(20).mkString(", ")
      logger.info(
        s"${tally.deadIds.size} id(s) were not found. They stay on the not-found list and every " +
          s"later harvest asks for them again. First: $sample"
      )
    }

    // A seed that mostly fails to resolve means something is wrong upstream, not
    // that the hub withdrew most of its collection. Refuse to publish that.
    if (seed.nonEmpty) {
      val goneFromSeed = tally.deadIds.asScala.count(seeded)
      val resolved = (seed.size - goneFromSeed).toDouble / seed.size
      if (resolved < MinResolvedFraction)
        throw new RuntimeException(
          f"Only ${resolved * 100}%.1f%% of seeded ids resolved (${seed.size - goneFromSeed} of ${seed.size}). " +
            f"Expected at least ${MinResolvedFraction * 100}%.0f%%. Refusing to publish a " +
            f"harvest this far below the seed; investigate before re-running."
        )
    }

    // STEP 3: everything above measures the run against ids we hold. This
    // measures it against what the hub says it publishes. Asked for last, so
    // the target is as close in time to the tally as it gets. The hub counts
    // what search lists, one for each group of merged records, so that is
    // what is counted here too: passing does not show the merged ones were
    // all found.
    val listed = countListed()
    if (listed != written.size)
      logger.info(
        s"${Utils.formatNumber(written.size.toLong)} record(s) written make up " +
          s"${Utils.formatNumber(listed)} as the hub lists them; the rest are merged with one of those"
      )
    val published = fetchPublishedTotal()
    tallyNotes = HarvestTally.notes(published, listed, written.size.toLong)
    tallyCheck(published, listed, maxShortfall) match {
      case TallyMatches(message)    => logger.info(message)
      case TallyWithin(message)     => logger.warn(s"$hub TALLY GAP: $message")
      case TallyUnverified(message) if seed.isEmpty =>
        // With a seed, the lookups measured the run against everything held
        // before. With none, nothing has measured it against anything.
        throw new RuntimeException(
          s"$message This hub had no seed, so nothing else says the set was read in full. Refusing to publish."
        )
      case TallyUnverified(message) => shout(logger, s"$hub TALLY NOT VERIFIED: $message")
      case TallyShort(message)      => throw new RuntimeException(message)
      case _: TallyUnanswered       => throw new BaseQueryUnanswered
    }

    // Flush and close the Avro writer before Spark reads the file (issue #760).
    closeWriterOnce()
    val harvested = spark.read.format("avro").load(tmpOutStr)
    // Last, and fatal if it fails: once this harvest is the seed, an id it did
    // not find is held nowhere but on this list.
    bank.foreach(saveMissing(_, missing, tally, seeded))
    harvested
  } finally {
    // Every other way out of this method -- an empty seed, a refused route
    // probe, a worker exception re-raised from futures.get(), the
    // resolved-fraction floor, the tally check -- would otherwise leave the
    // writer open on a file that cleanUp() is about to delete.
    closeWriterOnce()
  }

  /** Banks the ids slicing read that are neither seeded nor banked already.
    * Never fatal, and never in the way of whatever exception is already
    * leaving the pass.
    */
  private def bankSliced(bank: Option[Path], written: java.util.Set[String], seeded: Set[String]): Unit =
    bank.foreach { dir =>
      Try {
        val held = PrimoIdDiscovery.readBank(dir)
        val fresh = written.asScala.toSeq.filterNot(id => seeded(id) || held(id)).sorted
        if (fresh.nonEmpty) {
          val name = SlicedFilePrefix + LocalDateTime.now().format(PrimoIdDiscovery.FileTimestamp) + PrimoIdDiscovery.IdFileSuffix
          val path = PrimoIdDiscovery.writeBank(dir, name, fresh)
          logger.info(s"Slicing read ${fresh.size} id(s) held nowhere else; banked to $path")
        }
      } match {
        case Failure(e) => logger.warn(s"Could not bank the ids slicing read (${messageOf(e)})")
        case _          => ()
      }
    }

  /** Writes the not-found list as this harvest leaves it. Throws if it
    * cannot: the harvest must not become the next seed without it.
    */
  private def saveMissing(dir: Path, before: Map[String, Missing], tally: LookupTally, seeded: Set[String]): Unit = {
    val settled = tally.aliases.asScala.collect { case (id, record) if seeded(record) => id }.toSet
    val next = nextMissing(before, tally.deadIds.asScala.toSet, settled, LocalDate.now().toString)
    Try(writeMissing(dir, next)) match {
      case Success(_) =>
        if (next.nonEmpty)
          logger.info(s"${next.size} id(s) are on the not-found list (${dir.resolve(MissingFileName)})")
      case Failure(e) =>
        throw new RuntimeException(
          s"$hub: the not-found list could not be saved (${messageOf(e)}). ${tally.deadIds.size} id(s) this " +
            s"harvest did not find are in neither its output nor that list, so publishing it would let " +
            s"them go. Refusing to publish; fix ${dir.resolve(MissingFileName)} and re-run.",
          e
        )
    }
  }

  /** How deep one query may page on this tenant today. */
  private def measuredCap(): Cap = PrimoIdDiscovery.measureCap(
    shortName,
    tenant,
    PrimoIdDiscovery.configuredCap(shortName, conf.harvest.discovery),
    (settings.restSeconds * 1000).toLong,
    logger,
    () => guardQuota()
  )

  /** Step 1: reads the hub's set by slicing it.
    *
    * A tenant that cannot be sliced, and slices that could not be read in
    * full, are reported and are not failures: every id held is looked up
    * afterwards whatever this read. What does stop the harvest is thrown from
    * inside -- the quota reserve, a record that could not be written -- and is
    * not caught here.
    */
  private def slicePass(cap: Cap, onDoc: (String, JValue) => Unit): SlicePassResult = {
    val d = conf.harvest.discovery
    if (!tenant.titleCutsStayInSet)
      shout(
        logger,
        s"$hub NOT CUT BY TITLE: harvest.query (${tenant.baseQuery}) narrows the view and " +
          s"harvest.discovery.partitionBaseFacets does not restate it, so a title slice would read records " +
          s"the hub does not publish. Slicing by date only, or not at all if dates do not divide the set."
      )
    logger.info(
      s"Slicing with ${settings.workers} worker(s); one query reaches ${cap.ceiling} record(s) " +
        s"at ${cap.pageLimit} per page"
    )
    val result = new PrimoSlicePass(
      tenant.baseQuery,
      tenant.baseFacets,
      cap,
      settings.workers,
      sliceSearch,
      onDoc,
      titleCuts = tenant.titleCutsStayInSet,
      label = shortName,
      // The same field and alphabet discovery cuts its window by.
      titleField = d.partitionField.getOrElse(PrimoIdDiscovery.DefaultPartitionField),
      alphabet = PrimoIdDiscovery.splitChars(d.partitionAlphabet.getOrElse(PrimoIdDiscovery.DefaultAlphabet))
    ).run()
    result.unsupported match {
      case Some(why) =>
        shout(logger, s"$hub NOT SLICED: $why. Every record will be looked up by id.")
      case None if result.shortfalls.nonEmpty =>
        shout(
          logger,
          s"$hub SLICING INCOMPLETE: ${result.shortfalls.size} slice(s) were not read in full after " +
            s"${result.requests} request(s). The lookups that follow cover ids already held; a record " +
            s"in one of these slices that we have never held is missed. First: " +
            result.shortfalls.take(10).mkString("; ")
        )
      case None =>
        logger.info(s"Slicing read every slice in full, in ${result.requests} request(s)")
    }
    result
  }

  /** Asks once, and again while the answer is one a retry can fix, backing
    * off further each time. Returns the last answer.
    */
  private def retried[A](worthRetrying: A => Boolean)(once: => A): A = {
    var last = once
    var attempt = 1
    while (worthRetrying(last) && attempt < MaxRetries) {
      Thread.sleep((RetryBackoffSeconds * attempt * 1000).toLong)
      last = once
      attempt += 1
    }
    last
  }

  /** One search request, paced, with the quota guard in front of it. */
  private def searchOnce(url: URL): Try[JValue] = {
    guardQuota()
    val answer = Try(parse(readBody(url)))
    // The allowance already spent is not something a retry gets past, and
    // every retry is one more refused request against the institution.
    answer.failed.foreach { e =>
      if (messageOf(e).contains(PrimoQuota.SpentCode))
        throw new PrimoQuotaReserveReached(
          s"$hub: the institution's daily Primo API allowance is spent (${PrimoQuota.SpentCode}). Stopped. " +
            s"It resets at midnight GMT; re-run after that."
        )
    }
    // Pace AFTER the body is read and the connection is closed. Sleeping with the
    // connection open and the body unread makes the server drop it, which surfaces
    // as connection resets that look like rate limiting and get "fixed" by
    // increasing the delay -- which makes it strictly worse.
    Thread.sleep((settings.restSeconds * 1000).toLong)
    answer
  }

  /** One request of the slicing pass. A refusal is not retried: it is the
    * route or an offset past the tenant's cap, which tenants answer with 400,
    * 401 or 403, and neither changes on a second asking. A search the tenant
    * abandoned is, like any other request that got no answer.
    *
    * An abandoned search that was seen is what is returned unless a later
    * attempt got a real answer: see [[PrimoRefreshHarvester.afterAbandonment]].
    */
  private def sliceSearch(query: SliceQuery): Try[JValue] = {
    var abandoned: Option[Try[JValue]] = None
    val last = retried[Try[JValue]] {
      case Failure(e) =>
        val message = messageOf(e)
        !isForbidden(message) && !PrimoIdDiscovery.isRefusal(message)
      case Success(json) => searchGaveUp(json)
    } {
      val answer = searchOnce(tenant.searchUrl(query.q, query.facets, query.offset, query.limit, query.sort))
      if (answer.toOption.exists(searchGaveUp)) abandoned = Some(answer)
      answer
    }
    afterAbandonment(last, abandoned)
  }

  /** Stops the harvest while the institution still has requests left today.
    * See [[PrimoQuota]]: the allowance is shared with the library's own
    * systems, and spending the last of it breaks them until midnight GMT.
    */
  private def guardQuota(): Unit =
    // The key as configured, not `tenant`: settling `tenant` is itself a
    // request, and comes through here.
    PrimoQuota.remainingFor(settings.tenant.apiKey).filter(_ <= settings.quotaReserve).foreach { left =>
      throw new PrimoQuotaReserveReached(
        s"$hub: the institution's daily Primo API allowance is down to " +
          s"$left request(s), at or below the reserve of " +
          s"${settings.quotaReserve} this harvest leaves for the library's own use " +
          s"(harvest.quota.reserve). Stopped. The allowance resets at midnight GMT; re-run after that."
      )
    }

  /** Step 2: looks every id of `ids` up, `settings.workers` at a time. */
  private def lookupAll(
      forms: Seq[LookupForm],
      ids: Seq[String],
      tally: LookupTally,
      keep: (String, JValue) => Boolean
  ): Unit = {
    val total = ids.size
    val done = new AtomicInteger(0)
    val lastLogged = new AtomicLong(0)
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
          while (id != null && tally.routeLost.isEmpty) {
            lookup(forms, id) match {
              case Looked(Retrieved(doc), viaFallback) =>
                tally.consecutiveForbidden.set(0)
                if (keep(id, doc)) {
                  tally.found.incrementAndGet()
                  if (viaFallback) tally.byFallback.incrementAndGet()
                } else {
                  val record = recordIdOf(doc).getOrElse(id)
                  tally.aliases.put(id, record)
                  logger.warn(
                    s"$id is another name for $record, which is already held; " +
                      s"not written a second time"
                  )
                }
              case Looked(Gone, _) =>
                tally.consecutiveForbidden.set(0)
                tally.deadIds.add(id)
              case Looked(Forbidden(message), _) =>
                tally.failed.incrementAndGet()
                if (tally.consecutiveForbidden.incrementAndGet() >= RouteLostAfter)
                  tally.routeLost = Some(message)
              case Looked(failure: Unresolved, _) =>
                tally.consecutiveForbidden.set(0)
                tally.failed.incrementAndGet()
                logger.warn(s"Lookup failed for $id: ${failure.message}")
            }
            val sofar = done.incrementAndGet()
            if (sofar - lastLogged.get() >= LogEvery) {
              lastLogged.set(sofar.toLong)
              logger.info(
                s"Looked up ${Utils.formatNumber(sofar.toLong)} of ${Utils.formatNumber(total.toLong)} " +
                  s"(${Utils.formatNumber(tally.found.get().toLong)} retrieved, " +
                  s"${Utils.formatNumber(tally.deadIds.size.toLong)} gone, ${tally.failed.get()} failed)"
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
        // The caller's `finally` closes the writer, and a worker still
        // mid-lookup would then write to a closed file. Stop them, and wait
        // until they have stopped, before leaving.
        pool.shutdownNow()
        pool.awaitTermination(TimeoutSeconds * 2, TimeUnit.SECONDS)
        Thread.currentThread().interrupt()
        throw e
    }
    futures.foreach { future =>
      // Re-raise anything a worker died on, as itself and not wrapped.
      try future.get()
      catch { case e: java.util.concurrent.ExecutionException => throw Option(e.getCause).getOrElse(e) }
    }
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
  private def discoverAndLoadBanked(cap: Option[Cap]): Seq[String] = {
    def failed(e: Throwable): Unit = shout(
      logger,
      s"$hub DISCOVERY FAILED: ${messageOf(e)}. The refresh goes ahead with the ids already " +
        s"banked, but records added since the last successful discovery run will be missing from it."
    )
    localRoot match {
      case None => Seq.empty // `harvest` has said so: NO LOCAL DATA ROOT
      case Some(root) =>
        val banked = Try(new PrimoIdDiscovery(shortName, conf, root, cap, Some(tenant), () => guardQuota())) match {
          case Failure(e) =>
            failed(e)
            Seq.empty
          case Success(discovery) =>
            Try(discovery.run()) match {
              case Success(result) =>
                if (!result.complete) shout(logger, s"$hub DISCOVERY INCOMPLETE: ${result.summary}")
              // Not a failure of discovery's own: the hub's base query has
              // stopped answering, and nothing after this can see the set.
              case Failure(e: BaseQueryUnanswered) => throw e
              case Failure(e)                      => failed(e)
            }
            discovery.loadKnownIds(discovery.idFileNames()).toSeq.sorted
        }
        // Discovery reports a request the guard refused as one more failure
        // of its own. If that is what stopped it, stop here, and say why.
        guardQuota()
        banked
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
  private def retrying(form: LookupForm, recordId: String): LookupOutcome =
    retried[LookupOutcome](_.isInstanceOf[LookupFailed])(singleLookup(form, recordId))

  private def singleLookup(form: LookupForm, recordId: String): LookupOutcome =
    searchOnce(lookupUrl(tenant, form, recordId)) match {
      case Success(json) =>
        answeredDocs(json) match {
          case Some(docs) => selectRecord(docs, recordId, form)
          case None       => LookupFailed("the response said neither which records matched nor that none did")
        }
      case Failure(e) =>
        val message = messageOf(e)
        if (isForbidden(message)) Forbidden(message) else LookupFailed(message)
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
    *
    * A total of none is asked for again too, and so is a search the tenant
    * abandoned, which counts as one: see `PrimoIdDiscovery.EmptySetMessage`.
    * Once seen it stands unless a later attempt returns a real count. An
    * attempt that merely fails after it has not taken it back.
    */
  private def fetchPublishedTotal(): Option[Long] = {
    var sawNone = false
    val last = retried[Option[Long]](_.forall(_ <= 0)) {
      searchOnce(publishedTotalUrl(tenant)) match {
        case Success(json) =>
          val total = baseTotalOf(json).map(_.toLong)
          if (total.isEmpty) logger.warn("Published-total response carried no usable info.total")
          else if (total.contains(0L)) {
            sawNone = true
            logger.warn(
              if (searchGaveUp(json)) "Published-total search was abandoned by the tenant and reported a total of 0"
              else s"Published-total response reported a total of ${total.get}"
            )
          }
          total
        case Failure(e) =>
          logger.warn(s"Published-total request failed (${messageOf(e)})")
          None
      }
    }
    if (last.isEmpty && sawNone) Some(0L) else last
  }

  /** One GET, no hidden retries: see [[PrimoIdDiscovery.readBody]]. Retries
    * belong to the callers of [[retried]], which know which failures are
    * worth one.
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

  import scala.jdk.CollectionConverters._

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

  /** Requests in flight at once, for slicing and for lookups alike. Measured
    * on MWDL in December 2026: eleven slicing workers read about 18 records a
    * second where one read about 2, with nothing refused. With the default
    * half-second rest that is at most 24 requests a second, inside the 50 a
    * second and 1,500 a minute Ex Libris allows an institution.
    */
  val DefaultWorkers = 12

  /** Requests left for the institution's own use when a harvest stops itself.
    * See [[PrimoQuota]].
    */
  val DefaultQuotaReserve = 20000L

  /** Rounds of lookups made to follow records named as merged with one that
    * was itself only found by lookup. One is the norm.
    */
  val MaxLookupRounds = 5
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
    * @param workers      concurrent requests, slicing and lookups alike
    *                     (`harvest.lookup.workers`)
    * @param restSeconds  pause after each request, per worker (`harvest.sleep`)
    * @param maxShortfall tally tolerance (`harvest.lookup.maxShortfall`)
    * @param slice        read the set by slicing it before looking ids up.
    *                     On unless `harvest.slice.enabled` overrides it
    * @param quotaReserve requests of the institution's daily allowance to
    *                     leave unspent (`harvest.quota.reserve`)
    */
  case class RefreshSettings(
      tenant: PrimoTenant,
      lookup: Option[LookupForm] = None,
      workers: Int = DefaultWorkers,
      restSeconds: Double = DefaultRestSeconds,
      maxShortfall: Double = DefaultMaxShortfall,
      slice: Boolean = true,
      quotaReserve: Long = DefaultQuotaReserve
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
      maxShortfall = number(h.lookup.maxShortfall, "lookup.maxShortfall", DefaultMaxShortfall)(_.toDouble),
      slice = !PrimoIdDiscovery.isOff(h.sliceEnabled),
      quotaReserve = number(h.quotaReserve, "quota.reserve", DefaultQuotaReserve)(_.toLong)
    )
    if (settings.quotaReserve < 0) fail(s"harvest.quota.reserve must not be negative (got ${settings.quotaReserve})")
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

  /** Counters shared by the workers of the lookup step. */
  class LookupTally {
    val found = new AtomicInteger(0)
    val failed = new AtomicInteger(0)
    val byFallback = new AtomicInteger(0)
    val consecutiveForbidden = new AtomicInteger(0)
    // Ids a lookup asked for and was told do not exist.
    val deadIds: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()
    // Ids that turned out to be a second name for a record already written,
    // each with the id that record goes by.
    val aliases = new ConcurrentHashMap[String, String]()
    @volatile var routeLost: Option[String] = None
  }

  /** Where the not-found list is kept, beside the banked ids. Not an id file:
    * it does not end in `.ids`, so nothing reads it as one.
    */
  val MissingFileName = "_NOT_FOUND.tsv"

  /** Names the id files slicing banks, apart from discovery's dated ones. */
  val SlicedFilePrefix = "sliced-"

  /** An id that was asked for and not found.
    *
    * Nothing is retired on these figures. A lookup that finds nothing is how
    * a withdrawn record looks, and also how a live one looks on a day Primo's
    * index is wrong about it, so every id on the list is asked for again by
    * every harvest; a withdrawn one costs a request each time. The figures
    * are kept so that a person can see which ids have been gone how long.
    *
    * @param misses harvests in a row it has been missing from
    * @param since  the day it was first missing
    */
  case class Missing(misses: Int, since: String)

  /** Parses the not-found list: `id<TAB>misses<TAB>since`. Lines that do not
    * parse are dropped, which at worst forgets an id that is no longer found.
    */
  def parseMissing(lines: Iterator[String]): Map[String, Missing] =
    lines
      .map(_.split("\t", -1))
      .collect { case Array(id, misses, since) if id.trim.nonEmpty && Try(misses.trim.toInt).isSuccess =>
        id.trim -> Missing(misses.trim.toInt, since.trim)
      }
      .toMap

  def formatMissing(missing: Map[String, Missing]): Seq[String] =
    missing.toSeq.sortBy(_._1).map { case (id, m) => s"$id\t${m.misses}\t${m.since}" }

  /** Reads the not-found list. No file is an empty list; a file that cannot
    * be read is an error, because these ids are held nowhere else and a run
    * that went on without them would write the list back without them.
    */
  def readMissing(dir: Path): Map[String, Missing] = {
    val file = dir.resolve(MissingFileName)
    if (!Files.exists(file)) Map.empty
    else parseMissing(Files.readAllLines(file, StandardCharsets.UTF_8).asScala.iterator)
  }

  /** Writes the list whole, beside the old one, and moves it into place, so
    * that a write cut short leaves the old list and not half of the new.
    */
  def writeMissing(dir: Path, missing: Map[String, Missing]): Unit = {
    Files.createDirectories(dir)
    val draft = Files.createTempFile(dir, MissingFileName, ".tmp")
    try {
      Files.write(draft, formatMissing(missing).asJava, StandardCharsets.UTF_8)
      Files.move(draft, dir.resolve(MissingFileName), StandardCopyOption.REPLACE_EXISTING)
    } finally Files.deleteIfExists(draft)
  }

  /** The not-found list as a harvest leaves it.
    *
    * An id that was looked up and not found goes on, or has its count raised.
    * An id that was found STAYS, for now: it comes off when a later harvest
    * starts and finds it in its seed, which is the proof that the harvest that
    * found it was published. Taking it off here, before this harvest's output
    * is committed, would lose it if that commit then failed. The one id taken
    * off here is a second name for a record that this harvest's seed already
    * held under its own id: the second name will never be in a seed itself,
    * and the record is not lost with it. A second name for a record that is
    * new to this harvest stays, as any found id does.
    *
    * @param before  the list the harvest started with, less what its seed held
    * @param gone    ids this harvest looked up and did not find
    * @param settled ids that proved to be another name for a record the seed
    *                holds
    * @param today   the day to date a first miss from
    */
  def nextMissing(
      before: Map[String, Missing],
      gone: Set[String],
      settled: Set[String],
      today: String
  ): Map[String, Missing] =
    (before.keySet ++ gone).toSeq.flatMap { id =>
      if (settled(id)) None
      else if (gone(id)) Some(id -> before.get(id).map(m => m.copy(misses = m.misses + 1)).getOrElse(Missing(1, today)))
      else before.get(id).map(id -> _)
    }.toMap

  /** The ids still to look up: each once, in the order given, less every
    * record already written.
    */
  def lookupQueue(ids: Seq[String], written: java.util.Set[String]): Seq[String] =
    ids.distinct.filterNot(written.contains)

  /** How many records the hub's published total would count among those
    * read. Search lists a group of merged records once and the total counts
    * it once, so records are counted against the total by group and not one
    * each.
    *
    * Two records are in one group when either names the other, directly or
    * through a third. It does not take both to say so: the record search
    * lists names the rest, and one of the rest, looked up by id, may name
    * nobody.
    *
    * @param named each record read, with the ids it names as merged with it
    */
  def listingCount(named: Iterable[(String, Seq[String])]): Long = {
    // Each id that has been joined to a group, and the id it was joined under.
    val joined = scala.collection.mutable.HashMap.empty[String, String]
    @scala.annotation.tailrec
    def group(id: String): String = joined.get(id) match {
      case Some(under) => group(under)
      case None        => id
    }
    for ((record, merged) <- named; member <- merged) {
      val (a, b) = (group(record), group(member))
      if (a != b) joined.put(a, b)
    }
    named.iterator.map { case (record, _) => group(record) }.toSet.size.toLong
  }

  /** The record ids a record names as merged with it.
    *
    * A tenant that merges records it considers duplicates lists one of each
    * group in search results, and that one carries the others' numbers in
    * `pnx.display.dedupmemberids`. They are bare numbers, where a record id
    * has a prefix (`alma9942863689102001` names `9942864182002001`), so the
    * record's own prefix is put back: a lookup is matched on the full id.
    */
  def dedupMembersOf(doc: JValue): Seq[String] =
    PrimoIdDiscovery.recordIdOf(doc).map(dedupMembersOf(doc, _)).getOrElse(Seq.empty)

  /** As above, for a caller that already has the record's id. */
  def dedupMembersOf(doc: JValue, recordId: String): Seq[String] = {
    val named = doc \ "pnx" \ "display" \ "dedupmemberids" match {
      case JArray(values) => values.collect { case JString(v) => v }
      case JString(v)     => List(v)
      case _              => Nil
    }
    if (named.isEmpty) Seq.empty
    else {
      val prefix = recordId.takeWhile(!_.isDigit)
      named
        .flatMap(_.split("""[\s;,]+"""))
        .map(_.trim)
        .filter(_.nonEmpty)
        .map(m => if (m.head.isDigit) prefix + m else m)
        .distinct
    }
  }

  sealed trait TallyOutcome { def message: String }

  /** Harvested at least as many records as the hub reports. */
  case class TallyMatches(message: String) extends TallyOutcome

  /** Short of the hub's total, but inside the tolerance. */
  case class TallyWithin(message: String) extends TallyOutcome

  /** Short of the hub's total by more than the tolerance. */
  case class TallyShort(message: String) extends TallyOutcome

  /** The hub reported a total of none: it is not answering its base query. */
  case class TallyUnanswered(message: String) extends TallyOutcome

  /** The hub's total could not be obtained, so nothing was compared. */
  case class TallyUnverified(message: String) extends TallyOutcome

  /** What a retried request comes to, given its last attempt and an abandoned
    * search seen on an earlier one.
    *
    * The abandoned search stands unless the last attempt counted something.
    * It says more than a failure does, or than a 200 with no count in it: on
    * the hub's base query it stops the run, where a count that could not be
    * read merely leaves the set unsliced and the harvest to go on.
    */
  def afterAbandonment(last: Try[JValue], abandoned: Option[Try[JValue]]): Try[JValue] = last match {
    case Success(json) if PrimoIdDiscovery.totalOf(json).isDefined => last
    case _                                                         => abandoned.getOrElse(last)
  }

  /** Compares the harvest's record count against the hub's published total.
    *
    * Only a shortfall can fail: holding more than the total is what a
    * collection that shrank during the run looks like, and the records are
    * real. An unobtainable total is reported as unverified rather than
    * treated as a failure -- the lookups themselves succeeded, and discarding
    * them because one count request did not is the worse outcome. A total of
    * none is a failure: see `PrimoIdDiscovery.EmptySetMessage`.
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
    case Some(total) if total <= 0 => TallyUnanswered(PrimoIdDiscovery.EmptySetMessage)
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
              f"The hub publishes records this harvest does not hold -- ones slicing did " +
              f"not reach, that were never seeded and that discovery did not find. Refusing " +
              f"to publish; the missing ids need finding and adding to the seed."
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
    * offset past 0, so a 403 there really is the route. The slicing pass does
    * page, inside the cap it has just measured; a 403 there is not retried
    * and is reported as a slice that could not be read.
    */
  def isForbidden(message: String): Boolean =
    PrimoIdDiscovery.statusOf(message) match {
      case Some(status) => status == 403
      case None =>
        val text = Option(message).getOrElse("").toLowerCase
        text.contains("forbidden") || text.contains("not allowed")
    }
}
