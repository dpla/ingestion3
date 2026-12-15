package dpla.ingestion3.harvesters.api

import dpla.ingestion3.confs.{Discovery, i3Conf}
import org.apache.logging.log4j.Logger
import dpla.ingestion3.utils.HttpUtils
import org.apache.logging.log4j.LogManager
import org.json4s.JsonAST.{JArray, JDouble, JInt, JLong, JString, JValue}
import org.json4s.jackson.JsonMethods.parse

import java.net.http.HttpRequest
import java.net.{URI, URL, URLEncoder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.{Duration, LocalDate, LocalDateTime, ZoneOffset}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** Finds record ids a hub has added recently, and writes them to an id file.
  *
  * WHY THIS EXISTS SEPARATELY FROM THE HARVEST
  * -------------------------------------------
  * Primo caps how deep a single query can page, so DPLA harvests these hubs
  * with [[PrimoRefreshHarvester]]: it slices the hub's set where the tenant
  * can be sliced, and looks up by id everything it already knows. On a tenant
  * that cannot be sliced, a lookup is all there is, and it cannot find an id
  * we do not already hold. So this pass asks the `newrecords` facet for
  * everything added inside its window and banks the ids.
  *
  * The window is the problem. It reaches back a fixed number of days -- 90 at
  * most -- so on such a tenant any record added more than that before a
  * harvest is invisible to the harvest, and no later run will find it either.
  * Tying discovery to the harvest therefore forces the harvest schedule to be
  * shorter than the window, and a single missed harvest loses records
  * permanently.
  *
  * Discovery is cheap (a handful of requests) and the harvest is not, so they do
  * not belong on the same schedule. Running this weekly keeps every hub far
  * inside its window regardless of when the next harvest happens.
  *
  * WHAT IT DOES AND DOES NOT DO
  * ----------------------------
  * It writes **ids only**. It does not harvest records: a discovered id is
  * published when the next full harvest looks it up. So running this weekly does
  * not make records appear weekly -- it stops their ids from being lost.
  *
  * It is purely additive. It cannot detect deletions, and it cannot reconcile
  * its id count against the hub's total, because that total is the *net* of
  * additions and removals: a hub that adds 500 and withdraws 500 looks
  * unchanged. Corpus size is logged as a tripwire, not as a correctness check.
  *
  * STAYING UNDER THE PAGING CEILING
  * --------------------------------
  * A window can hold more records than the tenant will let one query page to.
  * Nothing about how to get round that is assumed from the hub's name or
  * config; each run works it out against the tenant as it finds it:
  *
  *   - THE CEILING is measured, not trusted. Ex Libris has changed it twice in
  *     a year. A configured cap is tried and, if the tenant refuses it, set
  *     aside for one found by probing.
  *   - THE WINDOW asked for is the narrowest one that still reaches back to the
  *     last complete run, so a weekly schedule normally reads a week and not a
  *     quarter.
  *   - AN OVERSIZED RESULT IS SLICED by whichever method demonstrably covers
  *     it. The candidates are the facets the tenant itself returned for that
  *     result, and a leading-character title prefix. None works everywhere --
  *     `begins_with` is a character prefix on one tenant and a whole-word match
  *     on another; a facet may be multi-valued, truncated, or absent from some
  *     records -- so a method is believed only on evidence: its slices add
  *     up to exactly what they are slicing AND share no record between them,
  *     or the ids read back are at least as many as the total. Adding up is
  *     not enough alone: two overlapping slices can add up to the total while
  *     a third record sits in neither. Each slice that is still too large is
  *     sliced again, by whatever works for it.
  *
  * A result no method covers is still read as far as it can be -- every id any
  * method reached is kept -- and the run is reported INCOMPLETE with what was
  * missed. Nothing is truncated silently.
  */
class PrimoIdDiscovery(
    shortName: String,
    conf: i3Conf,
    dataRoot: String,
    // The tenant's paging cap, when the caller has just measured it.
    knownCap: Option[Cap] = None,
    // The hub's tenant, when the caller has already settled its whole-view
    // query: see `PrimoTenant.settled`.
    knownTenant: Option[PrimoTenant] = None,
    // Called before every request this makes. A harvest passes its quota
    // guard, which throws to refuse the request.
    beforeRequest: () => Unit = () => ()
) {

  import PrimoIdDiscovery._

  private val logger = LogManager.getLogger(this.getClass)

  private val d: Discovery = conf.harvest.discovery

  private val configured: PrimoTenant = knownTenant.getOrElse(PrimoTenant.from(shortName, conf))

  // Lazy: settling the whole-view query is a request, and belongs to the run.
  // A tenant the caller supplied is used as it stands, settled or not: asking
  // again could get a different answer, and leave discovery searching one
  // query while the caller's tally counts another.
  private lazy val tenant: PrimoTenant =
    if (knownTenant.isDefined) configured
    else configured.settled(shortName, url => Try(parse(get(url))), message => logger.warn(message))

  private val facetName: String = d.newRecordsFacet.getOrElse(DefaultFacet)

  private val windows: Seq[String] =
    splitList(d.windows.getOrElse(DefaultWindows))

  // A hint, not an instruction: see `measureCap`.
  private val configuredCap: Option[Cap] = PrimoIdDiscovery.configuredCap(shortName, d)

  private val partitionField: String =
    d.partitionField.getOrElse(DefaultPartitionField)

  // No alphabet, no title cuts: see `PrimoTenant.titleCutsStayInSet`.
  private val alphabet: Seq[String] =
    if (configured.titleCutsStayInSet) splitChars(d.partitionAlphabet.getOrElse(DefaultAlphabet)) else Seq.empty

  private val restMillis: Long =
    (number(shortName, d.restSeconds, "discovery.restSeconds", DefaultRestSeconds)(_.toDouble) * 1000).toLong

  private val maxDepth: Int =
    number(shortName, d.maxPartitionDepth, "discovery.maxPartitionDepth", DefaultMaxDepth)(_.toInt)

  /** Slicing methods that failed to cover a slice earlier in this run. They
    * are tried last from then on: a method that does not partition on this
    * tenant will not start to, and re-proving that costs a request per slice.
    */
  private val unreliable = mutable.Set.empty[String]

  // The bank is a directory on this machine. Under a remote root, `Paths.get`
  // would quietly make one named after the URI.
  require(!isRemote(dataRoot), s"Discovery keeps its ids on a local disk; --output $dataRoot is not one.")

  private val discoveryDir: Path =
    Paths.get(dataRoot, shortName, DiscoveryDirName)

  /** Set once per run by [[measureCap]]. */
  private var cap: Cap = Cap(0, 1)

  /** Search requests made this run, against [[MaxRequests]]. */
  private var requests = 0

  private def get(url: URL): String = {
    beforeRequest()
    requests += 1
    readBody(url)
  }

  /** Runs discovery and returns a summary. Throws only when the run cannot be
    * trusted at all; a partial result is written before any completeness failure
    * is raised, so nothing found is thrown away.
    */
  def run(now: LocalDateTime = LocalDateTime.now()): DiscoveryResult = {
    // Tripwire only -- see the class comment on why this cannot verify anything.
    val corpus = corpusTotal()
    // Before anything is written: a run that believed it would find nothing,
    // call itself complete, and narrow the next run's window past the gap.
    if (corpus.contains(0)) throw new BaseQueryUnanswered
    corpus.foreach(t => logger.info(s"$shortName: view reports $t record(s) in total"))

    cap = knownCap.getOrElse(measureCap())
    logger.info(
      s"$shortName: paging to offset ${cap.maxOffset} at ${cap.pageLimit} per page " +
        s"(one query reaches ${cap.ceiling} record(s))"
    )

    val history = idFileNames()
    val known = loadKnownIds(history)
    val lastComplete = lastCompleteRun().map(_.toLocalDate)

    // Only a run recorded as complete may narrow the window. An id file proves
    // that a run found something, not that it read everything.
    val window = chooseWindow(windows, lastComplete, now.toLocalDate).getOrElse(
      throw new RuntimeException(s"$shortName: no discovery windows configured")
    )
    logger.info(
      s"$shortName: ${known.size} id(s) already discovered; asking $facetName for '$window'" +
        lastComplete.map(day => s" (last complete run $day)").getOrElse("")
    )

    // Measured from the last COMPLETE run and nothing else. An id file dates a
    // run that found something, and a harvest dates a run that made a
    // discovery pass; neither says the window was read to the end, and a
    // partial run on day 85 must not hide what a run on day 95 can no longer
    // reach.
    gapWarning(lastComplete, now.toLocalDate, widestWindow(windows).flatMap(windowDays))
      .foreach(warning => shout(logger, s"${shortName.toUpperCase} DISCOVERY GAP: $warning"))

    val rootSlice = Slice()
    val root = probe(window, rootSlice).getOrElse(
      throw new RuntimeException(
        s"$shortName: could not read a record count for window '$window'. " +
          s"Refusing to treat an unreadable window as empty."
      )
    )
    logger.info(s"$shortName: '$window' holds ${root.total} record(s), ceiling is ${cap.ceiling}")

    val Collected(found, shortfalls) = collect(window, rootSlice, root, depth = 0)

    val fresh = found.diff(known)
    writeIds(fresh.toSeq, now)

    val result = DiscoveryResult(
      shortName = shortName,
      window = window,
      windowTotal = root.total,
      retrieved = found.size,
      fresh = fresh.size,
      corpusTotal = corpus,
      shortfalls = shortfalls
    )

    logger.info(result.summary)
    // Only a complete run counts as coverage. An incomplete one read part of
    // the window, and recording it would hide the rest from the gap warning
    // and let the next run narrow its window past what was missed.
    if (result.complete) writeLastCompleteRun(now)
    result
  }

  /** When discovery last read this hub's whole window, if it ever has. */
  def lastCompleteRun(): Option[LocalDateTime] =
    Try(
      new String(Files.readAllBytes(discoveryDir.resolve(LastRunFileName)), StandardCharsets.UTF_8).trim
    ).toOption.flatMap(parseLastRun)

  private def writeLastCompleteRun(now: LocalDateTime): Unit =
    Try {
      Files.createDirectories(discoveryDir)
      Files.write(
        discoveryDir.resolve(LastRunFileName),
        now.format(FileTimestamp).getBytes(StandardCharsets.UTF_8)
      )
    } match {
      case Success(_) => ()
      case Failure(e) =>
        // Not fatal: the ids are already written. The cost is a gap warning
        // that measures from an older run than it should.
        logger.warn(s"$shortName: could not record this discovery run (${messageOf(e)})")
    }

  private def measureCap(): Cap =
    PrimoIdDiscovery.measureCap(shortName, tenant, configuredCap, restMillis, logger, beforeRequest)

  /** Reads everything under `slice`, slicing it further if it is too large.
    *
    * Returns the distinct ids found, and everything that stopped the slice
    * being read in full. The two are returned together and belong to this
    * call alone: a slicing method that falls short is set aside without its
    * failures outliving it, so a later method that does cover the slice
    * leaves the run complete.
    */
  private def collect(window: String, slice: Slice, probed: Probe, depth: Int): Collected = {
    val what = if (slice.isRoot) s"window '$window'" else s"slice ${slice.label}"

    if (probed.total <= cap.ceiling) return readSlice(window, slice, probed, what)

    val spent = s"the run's budget of $MaxRequests requests is spent"
    if (depth >= maxDepth || budgetSpent) {
      // Read what one query can reach rather than nothing at all.
      val read = readSlice(window, slice, probed, what)
      val why = if (depth >= maxDepth) s"depth $maxDepth reached" else spent
      return Collected(
        read.ids,
        read.shortfalls :+ (s"$what holds ${probed.total}, above the ${cap.ceiling} ceiling, and was " +
          s"not sliced further ($why); read ${read.ids.size} of it")
      )
    }

    // Try each way of slicing until one is shown to cover the slice. Ids are
    // kept from every method tried; shortfalls only from the one relied on.
    val ids = mutable.LinkedHashSet.empty[String]
    def readChildren(attempt: Attempt): (Seq[collection.Set[String]], Seq[String]) = {
      val read = attempt.children.map { case (child, p) => collect(window, child, p, depth + 1) }
      read.foreach(ids ++= _.ids)
      (read.map(_.ids), read.flatMap(_.shortfalls))
    }
    var best: Option[Attempt] = None
    var bestProblems: Option[Seq[String]] = None // set once `best` has been read
    val methods = slicingMethods(slice, probed, cap.ceiling, facetName, alphabet)
      .sortBy(m => unreliable.contains(m.kind)) // stable: known failures go last
      .iterator
    while (!budgetSpent && methods.hasNext) {
      val method = methods.next()
      val attempt = Attempt(method, probeChildren(window, slice, method, probed.total))
      val better = best.forall(_.sum < attempt.sum)
      if (better) {
        best = Some(attempt)
        bestProblems = None
      }

      if (attempt.sum >= probed.total) {
        logger.info(
          s"$shortName: $what holds ${probed.total}; slicing by ${method.describe} " +
            s"(${attempt.children.size} slice(s), ${attempt.sum} row(s))"
        )
        val (childIds, problems) = readChildren(attempt)
        // As many distinct ids as the slice has rows: everything is in hand,
        // whatever any one method left unread.
        if (ids.size >= probed.total) return Collected(ids, Seq.empty)
        // The right split. If one of its slices could not be read in full,
        // cutting THIS slice another way will not read it either -- that
        // would only spend the budget re-reading the rest -- so the problem
        // goes up as it is.
        if (partitions(probed.total, attempt.sum, childIds)) return Collected(ids, problems)
        unreliable += method.kind
        if (better) bestProblems = Some(problems)
        logger.info(
          s"$shortName: ${method.describe} was not shown to cover $what " +
            s"(${ids.size} id(s) so far of ${probed.total} row(s)); trying another method"
        )
      } else {
        unreliable += method.kind
        logger.info(
          s"$shortName: ${method.describe} does not cover $what " +
            s"(${attempt.sum} of ${probed.total}); trying another method"
        )
      }
    }

    // Nothing proved coverage. Keep whatever was read; if the best split was
    // only probed, read it, so the run still banks what it can reach.
    val problems = bestProblems.getOrElse(best match {
      case Some(attempt) => readChildren(attempt)._2
      case None =>
        val read = readSlice(window, slice, probed, what)
        ids ++= read.ids
        read.shortfalls
    })
    val tried = best.map(a => s"best was ${a.method.describe}").getOrElse("no method applied")
    val budget = if (budgetSpent) s"; $spent" else ""
    Collected(
      ids,
      problems :+ (s"$what holds ${probed.total} and no way of slicing it was shown to cover it " +
        s"($tried$budget); read ${ids.size}")
    )
  }

  private def budgetSpent: Boolean = requests >= MaxRequests

  /** Pages one slice that fits under the ceiling (or as much of one that does
    * not as a single query reaches), reporting anything left unread.
    */
  private def readSlice(window: String, slice: Slice, probed: Probe, what: String): Collected = {
    val paged = pageAll(window, slice, probed)
    val problems = Seq(
      paged.failure.map(f => s"$what: $f"),
      Option.when(paged.rows < probed.total)(s"$what read ${paged.rows} of ${probed.total} row(s)"),
      // A row with no id is a record that was listed and could not be banked.
      Option.when(paged.unidentified > 0)(s"$what returned ${paged.unidentified} row(s) with no record id")
    ).flatten
    Collected(mutable.LinkedHashSet.from(paged.ids), problems)
  }

  /** Probes the slices a method would cut `slice` into. Empty slices are
    * dropped.
    *
    * A title-prefix split stops as soon as its slices account for the parent:
    * every remaining character can then only return nothing, and each costs a
    * request and a pause. Facet slices are few and are all read, because their
    * sum is what the caller judges them by. Either stops when the run's
    * request budget is spent; the short sum that leaves is read by the caller
    * as the method not covering the slice.
    */
  private def probeChildren(
      window: String,
      slice: Slice,
      method: SlicingMethod,
      parentTotal: Int
  ): Seq[(Slice, Probe)] = {
    val out = mutable.ArrayBuffer.empty[(Slice, Probe)]
    var sum = 0
    val stopEarly = method == ByTitlePrefix
    val children = method.children(slice, alphabet).iterator
    while (children.hasNext && !budgetSpent && !(stopEarly && sum >= parentTotal)) {
      val child = children.next()
      probe(window, child).filter(_.total > 0).foreach { p =>
        sum += p.total
        out += ((child, p))
      }
    }
    out.toSeq
  }

  /** Pages one slice as far as the tenant allows, continuing from the page the
    * probe already fetched.
    *
    * Returns distinct ids and how far into the result it read. The two differ:
    * Primo groups related holdings, so one record can occupy several rows and
    * `info.total` counts rows, not distinct records. Completeness is therefore
    * measured in rows -- a slice where every row was read is complete even
    * though it yielded fewer ids than `info.total`.
    *
    * Rows are counted as the deepest position reached, not as rows returned:
    * the last page is clamped to the ceiling and can repeat the page before
    * it, and repeated rows are not progress.
    *
    * A page that fails ends the read without discarding the pages before it.
    * The ids already in hand are returned with the failure, so they are banked
    * and the slice is reported unfinished.
    */
  private def pageAll(window: String, slice: Slice, probed: Probe): PagedSlice = {
    val ids = mutable.LinkedHashSet.empty[String]
    ids ++= probed.ids
    var rows = probed.rows
    var unidentified = probed.unidentified
    var failure: Option[String] = None

    // More to read while the last page was full and the tenant's own count has
    // not been reached -- the second test saves a request that could only come
    // back empty when a slice is an exact number of pages.
    def more(lastPage: Int): Boolean = lastPage == cap.pageLimit && rows < probed.total

    var lastPage = probed.rows
    // The offsets are fixed by the tenant's ceiling, so walk a precomputed
    // sequence rather than stepping a cursor. A clamped step can equal its own
    // predecessor, and a cursor that stops advancing while the page stays full
    // re-issues one request at the partner forever.
    val remaining = pageOffsets(cap.pageLimit, cap.maxOffset).drop(1).iterator
    while (failure.isEmpty && more(lastPage) && remaining.hasNext) {
      val offset = remaining.next()
      val url = tenant.searchUrl(qFor(slice), facetsFor(window, slice), offset, cap.pageLimit)
      Try(parse(get(url))) match {
        case Success(json) if searchGaveUp(json) =>
          failure = Some(s"the tenant abandoned the search at offset $offset")
        case Success(json) =>
          val docs = docsOf(json)
          lastPage = docs.size
          rows = math.max(rows, offset + docs.size)
          unidentified += unidentifiedIn(docs)
          ids ++= idsFrom(docs)
        case Failure(e) =>
          failure = Some(s"paging failed at offset $offset (${messageOf(e)})")
      }
      Thread.sleep(restMillis)
    }
    PagedSlice(ids.toSeq, rows, unidentified, failure)
  }

  /** Counts a slice and fetches its first page in one request.
    *
    * Asking for the count with `limit=1` and then re-issuing the same query for
    * page one doubles the request count of every slice, and a slice smaller than
    * one page is the common case when partitioning. The response's facet
    * counts come with it, and are what the next split is chosen from.
    */
  private def probe(window: String, slice: Slice): Option[Probe] = {
    val url = tenant.searchUrl(qFor(slice), facetsFor(window, slice), 0, cap.pageLimit)
    val outcome = Try(parse(get(url))) match {
      case Success(json) =>
        // Keep the ids and the row count, not the documents: a deep split
        // holds one probe per slice, and a page of PNX is large.
        if (searchGaveUp(json)) logger.warn(s"$shortName: the tenant abandoned the search for $slice")
        val docs = docsOf(json)
        totalOf(json).map(total =>
          Probe(total, idsFrom(docs), docs.size, facetCountsOf(json), unidentifiedIn(docs))
        )
      case Failure(e) =>
        logger.warn(s"$shortName: probe failed for ${slice.label} (${messageOf(e)})")
        None
    }
    Thread.sleep(restMillis)
    outcome
  }

  /** The view's record count, for the corpus tripwire. */
  private def corpusTotal(): Option[Int] = {
    // Settled outside the Try. A tenant that answers no whole-view query has
    // to stop the run here; caught, it would leave `tenant` to be settled
    // afresh by the next thing to read it, on whatever it was told then.
    val base = tenant
    val outcome = Try(parse(get(base.searchUrl(base.baseQuery, Seq.empty, 0, 1)))) match {
      case Success(json) => baseTotalOf(json)
      case Failure(e) =>
        logger.warn(s"$shortName: could not count the view (${messageOf(e)})")
        None
    }
    Thread.sleep(restMillis)
    outcome
  }

  private def targetOf(slice: Slice): (String, Seq[String]) =
    sliceTarget(tenant.baseQuery, tenant.baseFacets, partitionField, slice.prefix, slice.facets)

  /** The `q` clause: the hub's base query, or a prefix clause when the slice
    * is cut by title.
    */
  private def qFor(slice: Slice): String = targetOf(slice)._1

  /** Facet filters: the slice's own, then the window. */
  private def facetsFor(window: String, slice: Slice): Seq[String] =
    targetOf(slice)._2 :+ s"$facetName,include,$window"

  /** Filenames of everything in this hub's discovery directory.
    *
    * Listed once per run: both the known-id set and the gap warning's "when did
    * we last run" need this directory, and walking it twice for one filename is
    * waste that grows with the history.
    */
  private[api] def idFileNames(): Seq[String] = fileNamesIn(discoveryDir)

  /** Every id this hub has discovered before, so a run reports only what is new.
    *
    * Reads the whole history each run. At a few thousand ids a week that is
    * seconds and tens of MB after a year, so it is left simple -- but it is
    * O(every id ever discovered), with no ceiling. If that ever bites, write a
    * compacted set beside the dated files and read only that plus anything
    * newer; the dated files stay for audit and for the S3 sync.
    */
  private[api] def loadKnownIds(names: Seq[String]): Set[String] = readIdFiles(discoveryDir, names)

  private def writeIds(ids: Seq[String], now: LocalDateTime): Unit =
    if (ids.isEmpty)
      logger.info(s"$shortName: no previously unknown ids this run; nothing written")
    else {
      val path = writeBank(discoveryDir, now.format(FileTimestamp) + IdFileSuffix, ids)
      logger.info(s"$shortName: wrote ${ids.size} new id(s) to $path")
    }
}

/** The hub's base query returned a total of none. Its own type so that a
  * harvest can tell it from discovery's ordinary failures, which it survives.
  * See [[PrimoIdDiscovery.EmptySetMessage]].
  */
final class BaseQueryUnanswered extends RuntimeException(PrimoIdDiscovery.EmptySetMessage)

/** What identifies one hub's records on a Primo tenant, and how to ask for
  * them. Shared by discovery and the refresh harvester so that the two cannot
  * come to query different things.
  *
  * @param endpoint   Search API endpoint (`harvest.discovery.endpoint`)
  * @param viewParams the view (`harvest.discovery.viewParams`)
  * @param apiKey     `harvest.discovery.apiKey`, else `harvest.apiKey`
  * @param baseQuery  the hub's whole published set, before `alwaysFacets`
  *                   narrows it (`harvest.discovery.query`, else `harvest.query`)
  * @param wholeViewUnsettled the hub gave no base query, so its set is the
  *                   whole view, and `baseQuery` is only the first way of
  *                   asking for that: see `settled`
  * @param baseFacets the base query restated as facet clauses, for requests
  *                   where something else has taken over `q`
  *                   (`harvest.discovery.partitionBaseFacets`)
  * @param alwaysFacets facet clauses that narrow the hub's set and that the
  *                   tenant has no `q` form for, such as a source to leave
  *                   out. Every request carries them, the count of the whole
  *                   set included (`harvest.discovery.alwaysFacets`)
  */
case class PrimoTenant(
    endpoint: String,
    viewParams: Seq[(String, String)],
    apiKey: String,
    baseQuery: String,
    baseFacets: Seq[String] = Seq.empty,
    alwaysFacets: Seq[String] = Seq.empty,
    wholeViewUnsettled: Boolean = false
) {
  import PrimoIdDiscovery.{FacetJoin, WholeViewQueries, baseTotalOf, encode}

  /** This tenant with the whole-view query it answers, for a hub that gave no
    * base query. "Every record in the view" has more than one spelling, and
    * which one a tenant answers is the tenant's business, not the hub's: a
    * large view abandons the all-fields wildcard and still answers the
    * title-field one. The spellings are tried in order and the first that
    * returns a count is kept. A spelling is passed over only when the tenant
    * answered it with a total of none. If the very first request fails,
    * nothing has been learned: the first spelling stands unsettled and the
    * checks on the base query judge it. Once a spelling has been answered
    * with none, that is the base query counting zero, and only a count from a
    * later spelling takes it back. Another none, a failed request or an
    * answer with no count does not, and the run stops here: left to a later
    * check, the zero would be lost if that check's own request failed.
    *
    * A hub that sets a base query is returned as it is.
    *
    * @param search one search request, parsed
    * @param warn   told when a spelling other than the first is in use: it
    *               cannot see records with no title, so slicing, discovery and
    *               the tally target are that much smaller. Lookups by id are
    *               not narrowed to match: an untitled record already held is
    *               still the hub's, and is still fetched
    * @throws BaseQueryUnanswered if the tenant answered a spelling with a
    *               total of none and no later spelling returned a count
    */
  def settled(hub: String, search: URL => Try[JValue], warn: String => Unit): PrimoTenant =
    if (!wholeViewUnsettled) this
    else {
      @scala.annotation.tailrec
      def pick(left: Seq[String], passedOver: Seq[String]): PrimoTenant = left match {
        case q +: rest =>
          search(searchUrl(q, Seq.empty, 0, 1)).toOption.flatMap(baseTotalOf) match {
            case Some(0) => pick(rest, passedOver :+ q)
            case Some(_) =>
              if (passedOver.nonEmpty)
                warn(
                  s"${hub.toUpperCase} WHOLE VIEW READ AS $q: the tenant returned no count for " +
                    s"${passedOver.mkString(", ")}. Slicing, discovery and the tally target cannot see a " +
                    "record this query does not match, such as one with no title. One already held is still " +
                    "looked up by id and counted, so the tally can come out that many records too generous."
                )
              copy(baseQuery = q, wholeViewUnsettled = false)
            case None if passedOver.isEmpty => this
            case None                       => throw new BaseQueryUnanswered
          }
        case _ => throw new BaseQueryUnanswered
      }
      pick(WholeViewQueries, Seq.empty)
    }

  /** Whether a request whose `q` is a title clause still reads only this
    * hub's records. The clause displaces the base query, so it does only if
    * `baseFacets` restates that query, or the query was the whole view to
    * begin with. Where it does not, nothing may be cut by title: the slices
    * would hold records the hub does not publish to DPLA.
    */
  def titleCutsStayInSet: Boolean = baseFacets.nonEmpty || PrimoIdDiscovery.selectsWholeView(baseQuery)

  def searchUrl(q: String, facets: Seq[String], offset: Int, limit: Int, sort: Option[String] = None): URL = {
    val allFacets = facets ++ alwaysFacets
    val multiFacets =
      if (allFacets.isEmpty) Seq.empty else Seq("multiFacets" -> allFacets.mkString(FacetJoin))
    val params = viewParams ++ Seq("q" -> q) ++ multiFacets ++ sort.map("sort" -> _) ++ Seq(
      "offset" -> offset.toString,
      "limit" -> limit.toString,
      "apikey" -> apiKey
    )
    new URL(s"$endpoint?" + params.map { case (k, v) => s"${encode(k)}=${encode(v)}" }.mkString("&"))
  }
}

object PrimoTenant {

  /** Resolves a hub's tenant settings. The view and the key have no safe
    * default: they are what makes a request this hub's and not another's. A
    * hub with no base query publishes its whole view.
    */
  def from(shortName: String, conf: i3Conf): PrimoTenant = {
    import PrimoIdDiscovery.{DefaultEndpoint, WholeViewQueries, parseViewParams, splitFacets}
    val h = conf.harvest
    val d = h.discovery
    def set(value: Option[String]) = value.map(_.trim).filter(_.nonEmpty)
    def fail(message: String) = throw new RuntimeException(s"$shortName: $message")

    // None is a hub that publishes its whole view.
    val baseQuery = set(d.query).orElse(set(h.query))
    val viewParams = parseViewParams(d.viewParams.getOrElse(""))
    if (viewParams.isEmpty)
      fail(
        "harvest.discovery.viewParams is required (e.g. \"vid=DPLA,tab=dpla,scope=DPLA\"). " +
          "It names the Primo view and cannot be guessed."
      )
    PrimoTenant(
      endpoint = set(d.endpoint).getOrElse(DefaultEndpoint),
      viewParams = viewParams,
      apiKey = set(d.apiKey).orElse(set(h.apiKey)).getOrElse(
        fail("no API key. Set harvest.apiKey (or harvest.discovery.apiKey).")
      ),
      baseQuery = baseQuery.getOrElse(WholeViewQueries.head),
      baseFacets = splitFacets(d.partitionBaseFacets.getOrElse("")),
      alwaysFacets = splitFacets(d.alwaysFacets.getOrElse("")),
      wholeViewUnsettled = baseQuery.isEmpty
    )
  }
}

/** A slice's row count, the ids and row count of its first page, and the
  * tenant's facet counts for it, all from one request.
  */
private[api] case class Probe(
    total: Int,
    ids: Seq[String],
    rows: Int,
    facets: Seq[FacetCount] = Seq.empty,
    unidentified: Int = 0
)

/** What reading one slice produced: its distinct ids, and everything that
  * stopped it being read in full.
  */
private[api] case class Collected(ids: mutable.LinkedHashSet[String], shortfalls: Seq[String])

/** One facet of a result set, as the tenant reported it: each value and the
  * number of rows carrying it.
  */
case class FacetCount(name: String, values: Seq[(String, Int)]) {
  def sum: Int = values.map(_._2).sum
  def largest: Int = if (values.isEmpty) 0 else values.map(_._2).max
}

/** How deep one query may page: offsets up to `maxOffset`, `pageLimit` rows
  * each.
  */
case class Cap(maxOffset: Int, pageLimit: Int) {

  /** Deepest record any single query can reach. */
  def ceiling: Int = maxOffset + pageLimit
}

/** Part of a window: an optional title prefix and any number of facet clauses,
  * all of which a record must satisfy.
  */
case class Slice(prefix: String = "", facets: Seq[String] = Seq.empty) {
  def isRoot: Boolean = prefix.isEmpty && facets.isEmpty
  def label: String =
    if (isRoot) "(whole window)"
    else (Option(prefix).filter(_.nonEmpty).map(p => s"title^'$p'").toSeq ++ facets).mkString("[", " & ", "]")
}

/** A way of cutting a slice into smaller ones. Whether it actually covers the
  * slice on this tenant is for the caller to establish from the counts.
  */
sealed trait SlicingMethod {
  def describe: String

  /** What this method depends on working, on a given tenant. */
  def kind: String = describe
  def children(slice: Slice, alphabet: Seq[String]): Seq[Slice]
}

/** One slice per value of a facet the tenant returned for the result. */
case class ByFacet(facet: FacetCount) extends SlicingMethod {
  def describe: String = s"facet '${facet.name}'"
  def children(slice: Slice, alphabet: Seq[String]): Seq[Slice] =
    facet.values.map { case (value, _) =>
      slice.copy(facets = slice.facets :+ PrimoIdDiscovery.facetClause(facet.name, value))
    }
}

/** One slice per next character of the title. */
case object ByTitlePrefix extends SlicingMethod {
  def describe: String = "title prefix"
  def children(slice: Slice, alphabet: Seq[String]): Seq[Slice] =
    alphabet.map(c => slice.copy(prefix = slice.prefix + c))
}

/** One method tried on one slice: the non-empty slices it produced. */
private[api] case class Attempt(method: SlicingMethod, children: Seq[(Slice, Probe)]) {
  def sum: Int = children.map(_._2.total).sum
}

object PrimoIdDiscovery {

  private val RemoteRoot = """^[A-Za-z][A-Za-z0-9+.-]*://""".r

  /** True for a data root that is not a path on this machine: `s3a://...` and the like. */
  def isRemote(root: String): Boolean = RemoteRoot.pattern.matcher(root).find()

  val DefaultEndpoint = "https://api-na.hosted.exlibrisgroup.com/primo/v1/search"
  val DefaultFacet = "facet_newrecords"

  /** Primo's windows are cumulative -- 07 is a subset of 30, which is a subset
    * of 90 -- so only the widest is ever worth asking for. Listing them all lets
    * a tenant that exposes different values override this wholesale.
    */
  val DefaultWindows = "07 days back,30 days back,90 days back"

  val DefaultPartitionField = "title"
  val DefaultAlphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
  val DefaultRestSeconds = 1.0
  val DefaultMaxDepth = 6

  val DiscoveryDirName = "discovery"
  val IdFileSuffix = ".ids"

  /** One GET, no hidden retries.
    *
    * [[dpla.ingestion3.utils.HttpUtils.execute]] is the project's non-retrying
    * send -- the retries live in `makeGetRequest`, which is the wrong contract
    * here: a retry would multiply a refused request against the partner's
    * endpoint and blur a hard refusal into a slow failure. Callers that want a
    * retry decide for themselves which failures deserve one.
    */
  def readBody(url: URL, timeoutSeconds: Long = 60): String = {
    val response = HttpUtils.executeForResponse(
      HttpRequest
        .newBuilder()
        .uri(URI.create(url.toString))
        .timeout(Duration.ofSeconds(timeoutSeconds))
        .header("Accept", "application/json")
        .GET()
        .build()
    )
    PrimoQuota.record(url, Option(response.headers().firstValue(PrimoQuota.Header).orElse(null)))
    response.body()
  }

  /** Why a published total of none stops a harvest or a discovery run.
    *
    * No hub publishes nothing, so it is not the size of the set. It is what a
    * tenant reports when it gives up on the query (see [[searchGaveUp]]): MWDL's
    * whole-view query ran for 30 seconds and returned a total of 0, with a 200,
    * for days in December 2026. Everything that stands on the base query is then blind:
    * believed, slicing would read an empty set in full, discovery would find
    * nothing new and the tally would have no target, while lookups by id go
    * on working. A harvest with a seed would stand on old ids alone and miss
    * every new record.
    */
  val EmptySetMessage: String =
    "The hub's base query returned a total of 0. No hub publishes nothing: the tenant is " +
      "not answering that query, so slicing, discovery and the tally check cannot see the set. Refusing " +
      "to go on; re-run when the query returns a count again."

  /** Ways of asking for every record in a view, in the order they are tried
    * for a hub that sets no base query: see `PrimoTenant.settled`. All fields
    * first, because it is the only one that matches a record whatever it
    * lacks. Each must satisfy `selectsWholeView`.
    */
  val WholeViewQueries: Seq[String] = Seq("any,contains,**", s"$DefaultPartitionField,contains,**")

  /** Whether a base query selects everything in the view, so that a request
    * without it reads the same set: a bare wildcard search (`any,contains,**`).
    */
  def selectsWholeView(baseQuery: String): Boolean =
    Option(baseQuery).getOrElse("").split(",", 3) match {
      case Array(_, _, term) => term.trim.nonEmpty && term.trim.forall(_ == '*')
      case _                 => false
    }

  /** The `q` clause and facet filters that select a slice of a hub's set.
    *
    * A title prefix takes over `q`, which displaces the hub's base query, so
    * the facet form of that query has to be restated beside it. Without it
    * the request sees the whole view, and can read records the hub does not
    * publish to DPLA.
    */
  def sliceTarget(
      baseQuery: String,
      baseFacets: Seq[String],
      titleField: String,
      prefix: String,
      facets: Seq[String]
  ): (String, Seq[String]) =
    if (prefix.isEmpty) (baseQuery, facets)
    else (titleClause(titleField, prefix), baseFacets ++ facets)

  def titleClause(titleField: String, prefix: String): String = s"$titleField,begins_with,$prefix"

  /** Names of the files in a directory; none if it is missing or unreadable. */
  def fileNamesIn(dir: Path): Seq[String] =
    if (!Files.isDirectory(dir)) Seq.empty
    else
      Try {
        val stream = Files.list(dir)
        try stream.iterator().asScala.map(_.getFileName.toString).toVector
        finally stream.close()
      }.getOrElse(Seq.empty)

  /** The ids in those of `names` that are id files. Unreadable files are
    * skipped.
    */
  def readIdFiles(dir: Path, names: Seq[String]): Set[String] =
    names
      .filter(_.endsWith(IdFileSuffix))
      .flatMap(name => Try(parseIdFile(Files.readAllLines(dir.resolve(name)).asScala.iterator)).getOrElse(Seq.empty))
      .toSet

  /** Every id in a hub's id files: what discovery has banked, and what
    * slicing has.
    */
  def readBank(dir: Path): Set[String] = readIdFiles(dir, fileNamesIn(dir))

  /** Writes an id file beside discovery's own, so that the ids are held by
    * every later harvest whatever becomes of the run that found them.
    */
  def writeBank(dir: Path, name: String, ids: Seq[String]): Path = {
    require(name.endsWith(IdFileSuffix), s"an id file's name must end in $IdFileSuffix (got $name)")
    Files.createDirectories(dir)
    Files.write(dir.resolve(name), ids.asJava, StandardCharsets.UTF_8)
  }

  /** The paging cap a hub's config names, if it names one. A hint only: see
    * [[measureCap]].
    */
  def configuredCap(shortName: String, d: Discovery): Option[Cap] = {
    def optionalInt(value: Option[String], key: String): Option[Int] =
      value.map(_.trim).filter(_.nonEmpty).map(v => number(shortName, Some(v), s"discovery.$key", 0)(_.toInt))
    for {
      maxOffset <- optionalInt(d.maxOffset, "maxOffset")
      pageLimit <- optionalInt(d.pageLimit, "pageLimit")
    } yield Cap(maxOffset, pageLimit)
  }

  /** Works out how deep this tenant will let one query page, today.
    *
    * A configured cap is tried with a single request at its own deepest page.
    * If the tenant serves it, it stands. If not -- or if none is configured --
    * the deepest offset served is found by bisection, with no tenant's numbers
    * built in, and the cap derived from it. The derived cap assumes the
    * stricter of the two rules seen in the wild (`offset + limit` under a
    * ceiling, as opposed to each under its own), so it is valid on either.
    */
  def measureCap(
      shortName: String,
      tenant: PrimoTenant,
      configured: Option[Cap],
      restMillis: Long,
      logger: Logger,
      beforeRequest: () => Unit = () => ()
  ): Cap = {
    // Only the tenant refusing the offset says the offset is too deep. A
    // timeout or a 5xx says nothing, and reading one as a refusal would
    // settle on a cap far below the real one -- many times the requests,
    // against an allowance the hub's institution shares, with no error.
    def served(offset: Int, limit: Int): Boolean = {
      var answer: Option[Boolean] = None
      var attempt = 0
      var last = ""
      while (answer.isEmpty && attempt < CapProbeAttempts) {
        beforeRequest() // outside the Try: a refusal to send is not an answer about the offset
        Try(readBody(tenant.searchUrl(tenant.baseQuery, Seq.empty, offset, limit))) match {
          // A search the tenant abandoned also comes back 200, and says
          // nothing about the offset either.
          case Success(body) if Try(parse(body)).toOption.exists(searchGaveUp) =>
            last = "the tenant abandoned the search"
          case Success(_) => answer = Some(true)
          case Failure(e) =>
            last = messageOf(e)
            if (isRefusal(last)) answer = Some(false)
        }
        attempt += 1
        Thread.sleep(restMillis * (if (answer.isEmpty) attempt * 5L else 1L))
      }
      answer.getOrElse(
        throw new RuntimeException(
          s"$shortName: could not tell whether offset $offset is served ($last). Not guessing at the " +
            s"paging cap from a request that failed for some other reason."
        )
      )
    }
    configured.filter(c => served(c.maxOffset, c.pageLimit)).getOrElse {
      configured.foreach { c =>
        shout(
          logger,
          s"${shortName.toUpperCase} PAGING CAP CHANGED: the configured cap (offset ${c.maxOffset}, " +
            s"limit ${c.pageLimit}) was refused. Measuring what the tenant allows now; " +
            s"update harvest.discovery.maxOffset / pageLimit."
        )
      }
      val depth = servedDepth(offset => served(offset, 1)).getOrElse(
        throw new RuntimeException(
          s"$shortName: not even the first record was served. The endpoint is refusing " +
            s"the hub's base query outright; nothing can be read."
        )
      )
      derivedCap(depth)
    }
  }

  /** Tries a cap probe gets before its failure is taken to be something
    * other than the tenant refusing the offset.
    */
  val CapProbeAttempts = 3

  /** What the gateway answers an offset past the cap with: 403 as documented,
    * 401 on the guest tier, 400 from some tenants.
    */
  val RefusalStatuses: Set[Int] = Set(400, 401, 403)

  def isRefusal(message: String): Boolean = statusOf(message).exists(RefusalStatuses)

  private val ReportedStatus = """(?m)^Code: (\d{3})\b""".r

  /** The HTTP status of a failed request, as
    * [[dpla.ingestion3.utils.HttpUtils.execute]] reports it. `None` for a
    * failure that never got a response.
    */
  def statusOf(message: String): Option[Int] =
    ReportedStatus.findFirstMatchIn(Option(message).getOrElse("")).map(_.group(1).toInt)

  /** A warning nobody should scroll past. `discover.sh` and the people reading
    * a harvest log both look for these, so they are written one way.
    */
  def shout(logger: Logger, message: String): Unit = {
    logger.warn("!" * 78)
    logger.warn(message)
    logger.warn("!" * 78)
  }

  /** Reads a numeric setting, naming the key when it is not a number. */
  def number[A](shortName: String, raw: Option[String], key: String, default: A)(read: String => A): A =
    raw.map(_.trim).filter(_.nonEmpty) match {
      case None => default
      case Some(v) =>
        Try(read(v)).getOrElse(
          throw new RuntimeException(s"$shortName: harvest.$key is not a number ('$v')")
        )
    }

  /** Search requests one discovery run may make before it stops slicing and
    * reports what it could not reach. A window that slices cleanly needs a few
    * dozen; one that does not could otherwise probe a partner's endpoint for
    * hours without getting anywhere.
    */
  val MaxRequests = 1500

  /** Rows per page when the cap has to be derived rather than read from config. */
  val DefaultPageLimit = 100

  /** No tenant is expected to page deeper than this; the search for the cap
    * starts here. Well above the documented 2,000.
    */
  val MaxDepthProbed = 8192

  /** How many records deep one query may reach: one more than the deepest
    * offset `served` accepts, found by bisection. `None` if not even offset 0
    * is served.
    *
    * Assumes what every tenant seen so far does -- offsets are served up to a
    * point and refused beyond it. Costs about 13 requests whatever the answer.
    */
  def servedDepth(served: Int => Boolean, max: Int = MaxDepthProbed): Option[Int] =
    if (!served(0)) None
    else if (served(max - 1)) Some(max)
    else {
      var lo = 0 // deepest offset known to be served
      var hi = max - 1 // shallowest offset known to be refused
      while (hi - lo > 1) {
        val mid = (lo + hi) / 2
        if (served(mid)) lo = mid else hi = mid
      }
      Some(lo + 1)
    }

  /** A cap for a tenant known only to serve offsets below `depth`.
    *
    * Kept inside `offset + limit <= depth`, the stricter of the two rules
    * tenants apply, so it holds whichever rule this one uses.
    */
  def derivedCap(depth: Int): Cap = {
    require(depth >= 1, s"depth must be at least 1 (got $depth)")
    val pageLimit = math.min(DefaultPageLimit, depth)
    Cap(maxOffset = depth - pageLimit, pageLimit = pageLimit)
  }

  /** Days of slack added to the time since the last complete run when picking
    * a window: the facet's day boundaries are the tenant's, not ours.
    */
  val WindowMarginDays = 2L

  /** The window to ask for: the narrowest that still reaches back past the last
    * complete run, or the widest when there is no such run or none reaches.
    *
    * Windows are cumulative, so a narrower one is strictly less to page -- and
    * less likely to overflow the ceiling at all.
    */
  def chooseWindow(windows: Seq[String], lastComplete: Option[LocalDate], today: LocalDate): Option[String] = {
    val widest = widestWindow(windows)
    lastComplete match {
      case Some(last) if !last.isAfter(today) =>
        val needed = ChronoUnit.DAYS.between(last, today) + WindowMarginDays
        Option(windows).getOrElse(Seq.empty)
          .flatMap(w => windowDays(w).map(days => (w, days)))
          .filter(_._2 >= needed)
          .sortBy(_._2)
          .headOption
          .map(_._1)
          .orElse(widest)
      case _ => widest
    }
  }

  /** Whether slices that were read back divide what they slice with nothing
    * left over.
    *
    * Their counts adding up to the parent's is necessary and not sufficient:
    * slices `[A,B,C]` and `[C,D,E]` add up to six while `F` is in neither. So
    * the sum is believed only when the slices also share no id -- a partition
    * that adds up has nowhere to hide a missing record. Slices that overlap
    * prove nothing by their counts; the caller can still accept them on the
    * ids themselves, when as many distinct ids came back as the parent has
    * rows.
    *
    * @param parentTotal rows the parent reports
    * @param childSum    rows the slices report between them
    * @param childIds    the distinct ids read from each slice
    */
  def partitions(parentTotal: Int, childSum: Int, childIds: Seq[collection.Set[String]]): Boolean =
    childSum == parentTotal &&
      childIds.map(_.size).sum == childIds.foldLeft(Set.empty[String])(_ ++ _).size

  /** Values a config flag may take to mean on, and to mean off. */
  val OnValues = Set("true", "yes", "on", "1")
  val OffValues = Set("false", "no", "off", "0", "")

  /** True only for a flag that is plainly off; unset, on or a typo is not. */
  def isOff(raw: Option[String]): Boolean = raw.map(_.trim.toLowerCase).exists(v => v.nonEmpty && OffValues(v))

  /** True only for a flag that is plainly on; unset, off or a typo is off. */
  def isOn(raw: Option[String]): Boolean = raw.map(_.trim.toLowerCase).exists(OnValues)

  /** A facet with more values than this is not sliced by: each value is a
    * request, and a list that long is usually a truncated top-N anyway.
    */
  val MaxFacetSlices = 80

  /** The facet clause selecting one value of a facet the tenant reported.
    *
    * Creation date is the exception to `facet_<name>,include,<value>`: the
    * tenant reports it per year but only filters on it as a range.
    */
  def facetClause(name: String, value: String): String = RangeFacets.get(name) match {
    case Some(filter) => s"$filter,include,[$value TO $value]"
    case None         => s"facet_$name,include,$value"
  }

  /** Facets Primo reports by value but filters only as a range, and the name
    * each is filtered under.
    */
  val RangeFacets: Map[String, String] = Map("creationdate" -> "facet_searchcreationdate")

  /** Ways to slice a result that is too large to page, most promising first.
    *
    * Facets are judged from the counts the tenant already sent, at no cost in
    * requests. One qualifies only if its values add up to at least the whole
    * result (otherwise it demonstrably misses records -- a truncated value
    * list, or records without the field) and no single value is the whole
    * result (otherwise it does not divide anything).
    *
    * Order: facets whose every slice already fits under the ceiling; then the
    * title prefix; then facets that divide the result but leave slices needing
    * another cut. Qualifying is not proof -- the caller still checks what the
    * slices return.
    */
  def slicingMethods(
      slice: Slice,
      probed: Probe,
      ceiling: Int,
      windowFacet: String,
      alphabet: Seq[String]
  ): Seq[SlicingMethod] = {
    // A facet already filtered on (or the window itself) cannot divide further.
    val used = slice.facets.map(_.takeWhile(_ != ',')).toSet + windowFacet
    def clauseName(name: String) = facetClause(name, "x").takeWhile(_ != ',')
    val usable = probed.facets
      .filter(f => !used.contains(clauseName(f.name)))
      .filter(f => f.values.size >= 2 && f.values.size <= MaxFacetSlices)
      .filter(f => f.sum >= probed.total && f.largest < probed.total)
      // A facet whose values add up exactly is a partition on the counts
      // alone; one that adds up to more overlaps, and has to be read back
      // before it can be believed. Exact first, then the finest split.
      .sortBy(f => (f.sum != probed.total, f.largest))
    val (fitting, dividing) = usable.partition(_.largest <= ceiling)
    val byTitle = if (alphabet.nonEmpty) Seq(ByTitlePrefix) else Seq.empty
    fitting.map(ByFacet) ++ byTitle ++ dividing.map(ByFacet)
  }

  /** The top-level `facets` array of a Primo search response: the tenant's
    * own breakdown of the result set. Not to be confused with the `facets`
    * section inside each record's PNX.
    */
  def facetCountsOf(json: JValue): Seq[FacetCount] = json \ "facets" match {
    case JArray(facets) =>
      facets.flatMap { facet =>
        val values = facet \ "values" match {
          case JArray(vs) =>
            vs.flatMap { v =>
              (v \ "value", v \ "count") match {
                case (JString(value), JInt(count)) => Some(value -> count.toInt)
                case _                                                 => None
              }
            }
          case _ => Nil
        }
        facet \ "name" match {
          case JString(name) => Some(FacetCount(name, values))
          case _             => None
        }
      }
    case _ => Seq.empty
  }

  /** Holds the timestamp of the last run that read the whole window. Not an id
    * file: it does not end in [[IdFileSuffix]], so nothing reads it as one.
    */
  val LastRunFileName = "_LAST_COMPLETE_RUN"

  /** Parses the contents of [[LastRunFileName]]. */
  def parseLastRun(raw: String): Option[LocalDateTime] =
    Try(LocalDateTime.parse(Option(raw).getOrElse("").trim, FileTimestamp)).toOption

  /** Multiple facet clauses are joined by `|,|`, not `&` or a bare comma. */
  val FacetJoin = "|,|"

  def encode(s: String): String =
    URLEncoder.encode(s, StandardCharsets.UTF_8.name())

  /** Distinct ids carried by a page of results, in the order they appear.
    *
    * Primo groups related holdings, so the same `recordid` can occupy several
    * rows of one result set -- `title,begins_with,q` returns two rows for one
    * record. Collapsing them here is correct; what must NOT be done is to read
    * the smaller distinct count as evidence that records were missed, because
    * `info.total` counts rows. Completeness is measured in rows, by the caller.
    */
  def idsFrom(docs: Seq[JValue]): Seq[String] =
    docs.flatMap(recordIdOf).distinct

  /** Rows of a page that carry no usable record id. Such a row was listed by
    * the tenant and cannot be banked, so it is a shortfall, not a row read.
    */
  def unidentifiedIn(docs: Seq[JValue]): Int = docs.count(recordIdOf(_).isEmpty)

  val FileTimestamp: DateTimeFormatter =
    DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")

  /** Splits a comma-delimited config value, trimming and dropping blanks. */
  def splitList(raw: String): Seq[String] =
    Option(raw).getOrElse("").split(",").map(_.trim).filter(_.nonEmpty).toSeq

  /** Splits a config value holding one or more facet clauses.
    *
    * A clause is itself comma-delimited (`facet_local5,include,DPLA`), so
    * [[splitList]] would cut one clause into three fragments and the request
    * built from them matches nothing. Several clauses are separated the way
    * Primo joins them, with [[FacetJoin]].
    */
  def splitFacets(raw: String): Seq[String] =
    Option(raw).getOrElse("").split(java.util.regex.Pattern.quote(FacetJoin)).map(_.trim).filter(_.nonEmpty).toSeq

  /** Splits a config value into single-character partition prefixes. */
  def splitChars(raw: String): Seq[String] =
    Option(raw).getOrElse("").trim.toSeq.map(_.toString).filter(_.trim.nonEmpty)

  /** Parses `vid=DPLA,tab=dpla,scope=DPLA` into request parameters.
    *
    * A flat string rather than a config list: these are always simple key/value
    * pairs, and HOCON lists of objects make the conf file harder to read for the
    * one person who edits it.
    */
  def parseViewParams(raw: String): Seq[(String, String)] =
    splitList(raw).flatMap { pair =>
      pair.split("=", 2) match {
        case Array(k, v) if k.trim.nonEmpty => Some(k.trim -> v.trim)
        case _                              => None
      }
    }

  /** Days covered by a window value such as `90 days back`. */
  def windowDays(window: String): Option[Long] =
    """^\s*(\d+)\s*days?\s*back\s*$""".r
      .findFirstMatchIn(Option(window).getOrElse(""))
      .flatMap(m => Try(m.group(1).toLong).toOption)

  /** The window reaching furthest back. Values that do not parse are ignored
    * rather than guessed at, so a malformed entry cannot silently win.
    */
  def widestWindow(windows: Seq[String]): Option[String] =
    Option(windows).getOrElse(Seq.empty).filter(w => windowDays(w).isDefined) match {
      case Nil   => Option(windows).getOrElse(Seq.empty).headOption
      case valid => Some(valid.maxBy(w => windowDays(w).getOrElse(0L)))
    }

  /** Every offset a slice is paged at, in order, for this tenant's ceiling.
    *
    * Precomputed rather than stepped. A cursor that clamps to `maxOffset` can
    * return its own current value, and a paging loop that keeps going while the
    * page is full then re-issues one request at the partner forever. A finite
    * sequence cannot do that. The last entry lands exactly on `maxOffset` so the
    * records between the final whole step and the ceiling are still reached; it
    * overlaps the previous page, and callers dedupe.
    */
  def pageOffsets(pageLimit: Int, maxOffset: Int): Seq[Int] = {
    require(pageLimit > 0, s"pageLimit must be positive (got $pageLimit)")
    require(maxOffset >= 0, s"maxOffset must not be negative (got $maxOffset)")
    ((0 to maxOffset by pageLimit) :+ maxOffset).distinct.sorted
  }

  /** The message of a throwable, falling back to its toString, with any API
    * key removed. [[dpla.ingestion3.utils.HttpUtils.execute]] puts the whole
    * request URL in its error, and these messages go to logs and to Slack.
    */
  def messageOf(e: Throwable): String =
    Option(e.getMessage).getOrElse(e.toString).replaceAll("(?i)(apikey=)[^&\\s]+", "$1REDACTED")

  /** The `docs` array of a Primo search response; empty when there is none,
    * and for a search the tenant abandoned. A caller for whom "no rows" means
    * something asks [[searchGaveUp]] first.
    */
  def docsOf(json: JValue): List[JValue] = answeredDocs(json).getOrElse(Nil)

  /** The records a response lists, or `None` when it does not say.
    *
    * An empty `docs` array is the tenant saying nothing matched, and so is a
    * count of zero with no array. A 200 that carries neither is not an answer
    * at all -- a gateway's error page, a truncated body -- and a caller
    * deciding whether a record still exists must not read it as "gone".
    */
  def answeredDocs(json: JValue): Option[List[JValue]] = json \ "docs" match {
    case _ if searchGaveUp(json) => None
    case JArray(docs)            => Some(docs)
    case _                       => Option.when(totalOf(json).contains(0))(Nil)
  }

  /** Whether a response is a search the tenant abandoned, and not an answer.
    *
    * Primo VE stops a search that has run for 30 seconds and answers with a
    * 200, a total of 0 and an empty `docs` array: on its face, "nothing
    * matched". What gives it away is the count of the tenant's own index,
    * `info.totalResultsLocal`, which is -1 where a search that finished and
    * found nothing says 0. (Seen on MWDL in December 2026, whose whole-view
    * query did this for days. Primo Classic has no such field, so nothing
    * there is read as abandoned.)
    *
    * Believed, it reads as an empty slice, a record that is gone, or a hub
    * with nothing in it, so every reading of a count or of `docs` asks this
    * first.
    */
  def searchGaveUp(json: JValue): Boolean = {
    def number(field: String) = wholeNumber(json \ "info" \ field)
    number("total").contains(BigInt(0)) && number("totalResultsLocal").exists(_ < 0)
  }

  /** The count of a hub's base query, which is never truly none: a search
    * the tenant abandoned reads as 0 here, the same as a reported 0, and the
    * caller stops on it. See [[EmptySetMessage]].
    */
  def baseTotalOf(json: JValue): Option[Int] = if (searchGaveUp(json)) Some(0) else totalOf(json)

  /** `info.total` -- the hub's own count for a query, independent of paging.
    *
    * Only a whole, non-negative number that fits an `Int` is a count. Anything
    * else -- `-1`, `12.5`, a number past `Int.MaxValue` -- is unreadable, and
    * is reported as such and not truncated into something that looks like one.
    * So is the 0 of a search the tenant abandoned: see [[searchGaveUp]].
    */
  def totalOf(json: JValue): Option[Int] =
    if (searchGaveUp(json)) None
    else wholeNumber(json \ "info" \ "total").filter(n => n >= 0 && n.isValidInt).map(_.toInt)

  private def wholeNumber(value: JValue): Option[BigInt] = value match {
    case JInt(n)    => Some(n)
    case JLong(n)   => Some(BigInt(n))
    case JDouble(n) => Option.when(n.isWhole)(BigDecimal(n).toBigInt)
    case JString(s) => Try(BigInt(s.trim)).toOption
    case _          => None
  }

  /** Extracts a record id as a plain string.
    *
    * Primo nests `recordid` under `pnx.control` and wraps it in an array. Taking
    * `.toString` of the AST node yields `JArray(List(JString(...)))` rather than
    * the id, which is harmless while ids are only written out and wrong the
    * moment they are read back as a seed.
    */
  def recordIdOf(doc: JValue): Option[String] =
    (doc \\ "control" \ "recordid") match {
      case JString(id)                 => Some(id).filter(_.nonEmpty)
      case JArray(JString(id) :: _)    => Some(id).filter(_.nonEmpty)
      case _                           => None
    }

  /** Reads an id file, ignoring blank lines and `#` comments. Each id once, in
    * the order first seen: looking a duplicate up again is pure waste against
    * a partner's endpoint.
    */
  def parseIdFile(lines: Iterator[String]): Seq[String] =
    lines
      .map(_.trim)
      .filter(l => l.nonEmpty && !l.startsWith("#"))
      .toSeq
      .distinct

  /** Warns when more time has passed since the last discovery than the window
    * covers, because records added in the uncovered span are in neither the
    * previous run's output nor this one's -- and no later run will find them.
    */
  def gapWarning(
      last: Option[LocalDate],
      now: LocalDate,
      windowDays: Option[Long]
  ): Option[String] = {
    val days = windowDays.getOrElse(0L)
    last match {
      case None =>
        Some(
          s"no previous discovery run found. Any record added more than $days days " +
            s"before today is outside the window and will not be found by this run."
        )
      case Some(previous) =>
        val elapsed = ChronoUnit.DAYS.between(previous, now)
        if (elapsed <= days) None
        else
          Some(
            s"$elapsed days since the last discovery run ($previous), but the window " +
              s"reaches back only $days days. Records added between $previous and " +
              s"${now.minusDays(days)} are in neither, and no later run will find them."
          )
    }
  }
}

/** One paged query: the distinct ids it yielded, and how many result rows it
  * read. Rows are what `info.total` counts, so rows are what completeness is
  * measured against.
  *
  * @param unidentified rows that carried no usable record id
  * @param failure      why paging stopped early, if it did
  */
private[api] case class PagedSlice(
    ids: Seq[String],
    rows: Int,
    unidentified: Int = 0,
    failure: Option[String] = None
)

/** What a discovery run found, and anything that stops it being complete. */
case class DiscoveryResult(
    shortName: String,
    window: String,
    windowTotal: Int,
    retrieved: Int,
    fresh: Int,
    corpusTotal: Option[Int],
    shortfalls: Seq[String]
) {
  def complete: Boolean = shortfalls.isEmpty

  def summary: String = {
    val corpus = corpusTotal.map(t => s", view holds $t").getOrElse("")
    val base =
      s"$shortName discovery: $retrieved of $windowTotal id(s) in '$window' " +
        s"($fresh previously unknown$corpus)"
    if (complete) base
    else base + s"; INCOMPLETE -- ${shortfalls.size} problem(s): ${shortfalls.mkString("; ")}"
  }
}

/** The daily request allowance Ex Libris reports with every response.
  *
  * The allowance is per INSTITUTION and per day: it is shared by every key the
  * institution has and every kind of request, it resets at midnight GMT, and
  * when it is spent every further request -- ours and the library's own
  * integrations alike -- is refused with a 429 until then. The response header
  * gives what is left, never the allowance itself. (Measured in December 2026:
  * 200,000 a day for one hub's institution, 520,000 and 1,000,000 for two
  * others.)
  *
  * Kept per API key, since that is what tells one institution's requests from
  * another's here. The figure is what the last response said, so requests
  * already on their way when the reserve is reached still go: a harvest can
  * pass its reserve by about one request per worker.
  */
object PrimoQuota {

  val Header = "X-Exl-Api-Remaining"

  /** The error code of the 429 the gateway answers with once the day's
    * allowance is spent.
    */
  val SpentCode = "DAILY_THRESHOLD"

  /** What is left for a key, and the GMT day that was heard on. */
  private case class Balance(day: LocalDate, left: Long)

  private val remaining = new java.util.concurrent.ConcurrentHashMap[String, Balance]()

  /** The allowance is renewed at midnight GMT, so that is the day that counts. */
  private def today: LocalDate = LocalDate.now(ZoneOffset.UTC)

  private val KeyParam = """[?&]apikey=([^&]+)""".r

  /** The API key a request URL carries, if any, as it was before encoding. */
  def keyOf(url: URL): Option[String] =
    KeyParam
      .findFirstMatchIn(Option(url).map(_.toString).getOrElse(""))
      .map(m => java.net.URLDecoder.decode(m.group(1), StandardCharsets.UTF_8.name()))

  /** Notes what a response said is left. A missing or unreadable header
    * changes nothing: the last figure heard stands.
    */
  def record(url: URL, header: Option[String]): Unit = record(url, header, today)

  /** Within one GMT day the allowance only goes down, so the lowest figure
    * heard that day stands: responses from concurrent requests arrive out of
    * order, and a late one must not raise it again. The first response of a
    * new day starts afresh.
    */
  def record(url: URL, header: Option[String], today: LocalDate): Unit =
    for {
      key <- keyOf(url)
      left <- header.flatMap(h => Try(h.trim.toLong).toOption)
    } remaining.merge(
      key,
      Balance(today, left),
      (held, heard) => if (held.day == heard.day && held.left <= heard.left) held else heard
    )

  /** Requests left today for a key's institution, as last reported. `None`
    * until a response has said so today: yesterday's figure says nothing
    * about an allowance that has since been renewed.
    */
  def remainingFor(apiKey: String, today: LocalDate = today): Option[Long] =
    Option(remaining.get(apiKey)).filter(_.day == today).map(_.left)

  /** True once the institution has no more than `reserve` requests left. */
  def reserveReached(apiKey: String, reserve: Long): Boolean =
    remainingFor(apiKey).exists(_ <= reserve)
}

/** Raised to stop a harvest before it spends what is left of an institution's
  * daily request allowance.
  */
class PrimoQuotaReserveReached(message: String) extends RuntimeException(message)
