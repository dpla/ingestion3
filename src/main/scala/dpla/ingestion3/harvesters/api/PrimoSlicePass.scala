package dpla.ingestion3.harvesters.api

import org.apache.logging.log4j.LogManager
import org.json4s.JsonAST.JValue

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, Executors}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** One search request of the slicing pass, kept apart from its URL so that a
  * test can answer it without a tenant.
  */
case class SliceQuery(
    q: String,
    facets: Seq[String],
    offset: Int,
    limit: Int,
    sort: Option[String] = None
)

/** What a slicing pass did.
  *
  * @param published   rows the tenant reports for the hub's base query
  * @param requests    search requests made
  * @param shortfalls  everything that stopped a slice being read in full
  * @param unsupported why this tenant cannot be sliced this way at all, when
  *                    it cannot; nothing was read
  */
case class SlicePassResult(
    published: Option[Int],
    requests: Int,
    shortfalls: Seq[String],
    unsupported: Option[String] = None
) {
  def supported: Boolean = unsupported.isEmpty
  def complete: Boolean = supported && shortfalls.isEmpty
}

/** Reads a hub's whole published set by cutting it into slices one query can
  * page, and hands every record it reads to `onDoc`.
  *
  * WHY, WHEN EVERY RECORD CAN BE LOOKED UP BY ID
  * ---------------------------------------------
  * A lookup is one request per record. A page is one request per
  * `cap.pageLimit` records. Measured against MWDL in December 2026, slicing
  * cost about 0.09 requests per record, counting every request spent deciding
  * where to cut. That matters twice: the harvest is several times shorter, and
  * Ex Libris counts every request against a daily allowance that belongs to
  * the hub's whole institution, not to our key.
  *
  * It also reads what the hub publishes TODAY, so it finds records the seed
  * has never held -- including the ones `newrecords` cannot see, because they
  * were already in Primo when the hub started publishing them.
  *
  * HOW IT CUTS
  * -----------
  *   1. Dated and undated. Records with a creation date and records without
  *      must add up to the whole, or dates cannot be used to cut this tenant.
  *   2. Dated records, by bisecting the range of years until a range fits
  *      under the ceiling or is a single year.
  *   3. A single year (or the undated records) that is still too large, by the
  *      next character of the title, to any depth. Titles that continue with a
  *      space are cut on the character after the space.
  *   4. What no next character reaches -- a title that ends there, or goes on
  *      with punctuation ("B&B Diner", "L-O-U Symphony") -- is asked for as
  *      the slice less every longer prefix sent on to be read: `begins_with b NOT
  *      begins_with ba NOT begins_with bb ...`. Punctuation cannot be asked
  *      for directly: Primo drops it from the query, so `b&` is read as `b`.
  *      On Mississippi this reached 193 rows, 44 of them records no harvest
  *      had held (December 2026).
  *   5. Where the tenant will not answer that query, or does not narrow by
  *      it, the slice is paged under several sort orders instead, and
  *      reported, because whether that read all of the remainder cannot be
  *      told.
  *
  * WHAT IT DOES NOT GUARANTEE
  * --------------------------
  * It returns what SEARCH returns. A tenant that merges records it considers
  * duplicates lists one record per group, and counts groups: on MWDL that hid
  * about 7% of one source, and the published total hid them too. The merged
  * records are named on the one that is listed (`dedupmemberids`), and the
  * harvester looks those up. Nothing here can find a record search does not
  * list and no listed record names.
  *
  * Nor does every tenant cut this way. On Getty's older Primo only a fifth of
  * the records carry a searchable date and `begins_with` is not a prefix. That
  * is recognised from the counts, the pass reports itself unsupported, and the
  * harvester falls back to lookups alone.
  *
  * @param baseQuery  the hub's whole published set
  * @param baseFacets the base query restated as facets, for requests whose `q`
  *                   is a title clause
  * @param cap        how deep one query may page on this tenant
  * @param workers    slices read at once
  * @param search     one request, already paced and retried. May throw to stop
  *                   the pass outright (a spent quota, a lost route)
  * @param onDoc      called with every record read and its id; the same
  *                   record can arrive more than once, from any worker thread
  * @param titleCuts  whether a title clause stays inside the hub's set (see
  *                   `PrimoTenant.titleCutsStayInSet`). Without it only dates
  *                   cut: a slice they cannot cut small enough is read as far
  *                   as one query reaches, and a set they do not divide at
  *                   all is reported as one that cannot be sliced
  */
class PrimoSlicePass(
    baseQuery: String,
    baseFacets: Seq[String],
    cap: Cap,
    workers: Int,
    search: SliceQuery => Try[JValue],
    onDoc: (String, JValue) => Unit,
    titleCuts: Boolean = true,
    label: String = "primo",
    titleField: String = PrimoIdDiscovery.DefaultPartitionField,
    alphabet: Seq[String] = PrimoIdDiscovery.splitChars(PrimoIdDiscovery.DefaultAlphabet),
    maxPrefixLength: Int = PrimoSlicePass.DefaultMaxPrefixLength
) {

  import PrimoIdDiscovery.{baseTotalOf, docsOf, messageOf, recordIdOf, searchGaveUp, sliceTarget, totalOf}
  import PrimoSlicePass._

  private val logger = LogManager.getLogger(this.getClass)

  private val requests = new AtomicInteger(0)
  private val shortfalls = new ConcurrentLinkedQueue[String]()
  private val unsupported = new AtomicReference[Option[String]](None)

  /** Set once a title clause has matched more records than the slice it was
    * narrowing: `begins_with` is not a prefix on this tenant. Nothing is cut
    * by title after that, since proving it again costs a request per
    * character, per slice.
    */
  private val titleBroken = new AtomicBoolean(false)

  /** Set once a query with NOT has matched as much as the slice it was taken
    * from: the tenant does not narrow by it, and is not asked to again.
    */
  private val notIgnored = new AtomicBoolean(false)

  private val offsets: Seq[Int] = PrimoIdDiscovery.pageOffsets(cap.pageLimit, cap.maxOffset)

  // Slices are independent, and cutting one produces more of them, so they
  // are queued as they are found. `pending` counts slices queued or running;
  // the pass is over when it reaches zero.
  private val pool = Executors.newFixedThreadPool(math.max(1, workers))
  private val pending = new AtomicInteger(0)
  private val idle = new Object
  private val failure = new AtomicReference[Throwable](null)

  private def submit(work: => Unit): Unit = {
    pending.incrementAndGet()
    pool.execute(() =>
      try if (failure.get() == null && unsupported.get().isEmpty) work
      catch { case e: Throwable => failure.compareAndSet(null, e) }
      finally if (pending.decrementAndGet() == 0) idle.synchronized(idle.notifyAll())
    )
  }

  /** Runs the pass to the end. Throws what `search` or `onDoc` threw, and when the
    * hub's base query counts no records.
    */
  def run(): SlicePassResult =
    try {
      // A request that fails leaves the set unsliced and the lookups to do
      // the work; a search the tenant abandoned, here, stops the run.
      val published = count(baseQuery, Seq.empty, baseTotalOf)
      published match {
        case None =>
          unsupported.set(Some("the hub's base query could not be counted"))
        // Not an empty set read in full, and not a set that cannot be sliced:
        // a tenant that gives up on the query reports none.
        case Some(0) =>
          throw new BaseQueryUnanswered
        case Some(total) if total <= cap.ceiling =>
          submit(read("", Seq.empty, total, "the whole set"))
        case Some(total) =>
          (count(baseQuery, Seq(Dated)), count(baseQuery, Seq(Undated))) match {
            case (Some(dated), Some(undated)) if accountsFor(dated + undated, total) =>
              logger.info(s"$label: $total row(s) published; $dated dated, $undated undated")
              submit(cutByDate(MinYear, MaxYear, dated))
              if (undated > 0) submit(cutByTitle(Seq(Undated), "", undated, "undated"))
            case (dated, undated) if titleCuts =>
              logger.info(
                s"$label: creation dates do not divide the set " +
                  s"(dated ${dated.getOrElse("?")}, undated ${undated.getOrElse("?")}, of $total); cutting by title alone"
              )
              submit(cutByTitle(Seq.empty, "", total, "the whole set"))
            case (dated, undated) =>
              unsupported.set(
                Some(
                  s"creation dates do not divide the set (dated ${dated.getOrElse("?")}, undated " +
                    s"${undated.getOrElse("?")}, of $total) and title cuts are not available"
                )
              )
          }
      }
      idle.synchronized(while (pending.get() > 0) idle.wait(1000))
      Option(failure.get()).foreach(e => throw e)
      SlicePassResult(
        published = published,
        requests = requests.get(),
        shortfalls = shortfalls.asScala.toSeq,
        unsupported = unsupported.get()
      )
    } finally pool.shutdownNow()

  private def ask(query: SliceQuery): Try[JValue] = {
    requests.incrementAndGet()
    search(query)
  }

  private def count(q: String, facets: Seq[String], read: JValue => Option[Int] = totalOf): Option[Int] =
    ask(SliceQuery(q, facets, offset = 0, limit = 1)) match {
      case Success(json) => read(json)
      case Failure(e) =>
        logger.warn(s"$label: count failed for $q ${facets.mkString(" & ")} (${messageOf(e)})")
        None
    }

  private def target(prefix: String, facets: Seq[String]): (String, Seq[String]) =
    sliceTarget(baseQuery, baseFacets, titleField, prefix, facets)

  private def name(what: String, prefix: String): String =
    if (prefix.isEmpty) what else s"$what title^'$prefix'"

  // -- cutting ---------------------------------------------------------------

  private def cutByDate(lo: Int, hi: Int, total: Int): Unit =
    if (total <= 0) ()
    else if (total <= cap.ceiling) read("", Seq(years(lo, hi)), total, s"dated $lo-$hi")
    else if (lo == hi) cutByTitle(Seq(years(lo, hi)), "", total, s"dated $lo")
    else {
      val mid = (lo + hi) / 2
      (count(baseQuery, Seq(years(lo, mid))), count(baseQuery, Seq(years(mid + 1, hi)))) match {
        case (Some(lower), Some(upper)) if lower >= total && upper >= total =>
          // Each half as large as the whole: the range is not being applied,
          // and bisecting it would never get smaller.
          logger.info(s"$label: dated $lo-$hi is not divided by its halves ($lower and $upper of $total); cutting it by title")
          cutByTitle(Seq(years(lo, hi)), "", total, s"dated $lo-$hi")
        case (Some(lower), Some(upper)) =>
          // More than the whole is a record carrying two dates, read twice.
          // Fewer is a record in neither half.
          if (lower + upper < total && !accountsFor(lower + upper, total))
            shortfalls.add(s"dated $lo-$hi holds $total row(s) but its halves hold $lower + $upper")
          submit(cutByDate(lo, mid, lower))
          submit(cutByDate(mid + 1, hi, upper))
        case (lower, upper) =>
          // Read the half that could be counted; only the other is lost.
          lower.foreach(n => submit(cutByDate(lo, mid, n)))
          upper.foreach(n => submit(cutByDate(mid + 1, hi, n)))
          val lost = Seq(lower -> s"$lo-$mid", upper -> s"${mid + 1}-$hi").collect { case (None, range) => range }
          shortfalls.add(
            s"dated ${lost.mkString(" and ")} could not be counted and was not read; " +
              s"up to ${total - lower.getOrElse(0) - upper.getOrElse(0)} of the $total row(s) dated $lo-$hi"
          )
      }
    }

  /** Cuts a slice by the next character of the title. */
  private def cutByTitle(facets: Seq[String], prefix: String, total: Int, what: String): Unit = {
    val here = name(what, prefix)
    if (total <= cap.ceiling || !titleCuts || titleBroken.get() || prefix.length >= maxPrefixLength) {
      read(prefix, facets, total, here)
      return
    }
    // Every candidate with its count, zero included: see the second asking below.
    def counted(candidates: Seq[String]): Seq[(String, Int)] = candidates.flatMap { p =>
      val (q, f) = target(p, facets)
      count(q, f) match {
        case Some(n) => Some(p -> n)
        case None =>
          shortfalls.add(s"${name(what, p)} could not be counted")
          None
      }
    }
    def sum(counts: Seq[(String, Int)]): Int = counts.map(_._2).sum
    // A count of zero is not always the truth: a busy tenant has answered
    // zero for a prefix that held hundreds of records (BYU, December 2026).
    // So before anything is concluded from the parts falling short, every
    // prefix that counted zero is asked once more. It costs a request each,
    // and only where the parts do fall short.
    def recounted(empty: Seq[(String, Int)]): Seq[(String, Int)] = {
      val found = counted(empty.map(_._1)).filter(_._2 > 0)
      if (found.nonEmpty)
        logger.warn(
          s"$label: under $here, ${found.size} prefix(es) counted zero and then ${sum(found)} row(s) when asked " +
            s"again (${found.take(5).map(_._1).mkString("'", "', '", "'")}); read on the second count"
        )
      found
    }
    def coversTooLittle(counts: Seq[(String, Int)]): Boolean = prefix.isEmpty && sum(counts) < total * MinFirstCharacterCover
    val (first, firstEmpty) = counted(alphabet.map(prefix + _)).partition(_._2 > 0)
    // Asked again here where the first characters cover too little, since
    // that is about to decide whether the set can be sliced at all.
    val (next, nextEmpty) =
      if (!titleBroken.get() && coversTooLittle(first)) (first ++ recounted(firstEmpty), Seq.empty) else (first, firstEmpty)
    val covered = sum(next)

    // A real prefix cannot match more than what it is a prefix of. Where one
    // matches far more, `begins_with` means something else on this tenant,
    // everywhere. A record or two more is only the collection growing between
    // the request that counted the slice and the one that counted its part.
    if (next.exists(_._2.toLong > total.toLong * NotAPrefixFactor)) titleBroken.set(true)
    // And the first characters of every title account between them for most
    // titles. Where they do not, either that is true again or this one slice
    // is unusual (titles in another script, say), which cannot be told apart
    // from here: the slice is read as far as one query reaches, and only the
    // whole set failing this way says the tenant cannot be sliced at all.
    if (titleBroken.get() || coversTooLittle(next)) {
      val why = s"title prefixes do not divide $here ($covered of $total row(s) under ${next.size} prefix(es))"
      if (facets.isEmpty && prefix.isEmpty) unsupported.set(Some(why))
      else {
        logger.info(s"$label: $why; reading what one query reaches")
        read(prefix, facets, total, here)
      }
      return
    }

    // Reads the rows that the slices cut from this one do not reach, by
    // asking for the slice without them. `cut` is only the prefixes sent on
    // to be read: one that counted zero twice, or could not be counted, may
    // still hold records, and stays in what is left. With nothing cut, what
    // is left is the slice.
    //
    // A count of zero, or none, is asked again, as every count that decides
    // something is, the slice's own included. A tenant that answers with as many rows as the slice
    // holds now does not narrow by NOT, and is not asked again. That, a refusal,
    // or a base query of several clauses (chaining onto one would change
    // what its first clause means) leaves the whole slice to be paged.
    def readRest(rest: Int, cut: Seq[String]): Unit = {
      def paged(): Unit = read(prefix, facets, total, here, residue = Some(rest))
      val (q, f) = target(prefix, facets)
      if (cut.isEmpty) return read(prefix, facets, total, here)
      if (notIgnored.get() || q.contains(";")) return paged()
      val without = withoutPrefixes(q, titleField, cut)
      // Asked for only when what is left comes to as many rows as the slice
      // was counted at: either NOT took nothing out, or the slice has grown
      // since, and counting it again tells which.
      def twice(query: String): Option[Int] = count(query, f).filter(_ > 0).orElse(count(query, f))
      lazy val now = twice(q)
      val leftover = s"$here, no next character"
      twice(without) match {
        // Zero both times, where the parts fall `rest` short of the slice.
        // The count is not taken for the answer: the rows are asked for, as
        // far as one query reaches, and the slice is reported unless at
        // least `rest` came and there can be no more.
        case Some(0) =>
          val ids = ConcurrentHashMap.newKeySet[String]()
          val (rows, failed) = page(without, f, total, None, ids, leftover)
          if (failed || rows < rest || rows >= cap.ceiling)
            shortfalls.add(
              s"$leftover: counted zero twice where the parts fall $rest row(s) short of the slice; " +
                s"read ${ids.size} record(s)"
            )
        case Some(n) if n < total || now.exists(n < _) => readQuery(without, f, n, leftover)
        // Only a slice known to hold rows shows that NOT took nothing out.
        case Some(_) if now.exists(_ > 0) =>
          notIgnored.set(true)
          paged()
        case _ => paged()
      }
    }

    def dispatch(children: Seq[(String, Int)]): Unit = children.foreach { case (p, n) =>
      submit(cutByTitle(facets, p, n, what))
    }
    dispatch(next)

    if (covered < total) {
      // Titles that go on with a space are cut on the character after it.
      val afterSpace = if (prefix.isEmpty || prefix.endsWith(" ")) Seq.empty else alphabet.map(c => s"$prefix $c")
      val (spaced, spacedEmpty) = counted(afterSpace).partition(_._2 > 0)
      dispatch(spaced)
      val short = total - covered - sum(spaced)
      // Zero counts are asked again before the remainder is read as residue.
      val late = if (short <= 0) Seq.empty else recounted(nextEmpty ++ spacedEmpty)
      dispatch(late)
      val rest = short - sum(late)
      if (rest > 0) submit(readRest(rest, (next ++ spaced ++ late).map(_._1)))
    }
  }

  // -- reading ---------------------------------------------------------------

  /** Pages a slice under one sort order, handing on every record. Returns how
    * far into the result it read, and whether a request failed on the way:
    * Primo can list one record on several rows, and `info.total` counts rows,
    * so rows are what completeness is measured in.
    */
  private def page(q: String, facets: Seq[String], total: Int, sort: Option[String], ids: java.util.Set[String], what: String): (Int, Boolean) = {
    var rows = 0
    var full = true
    var failed = false
    val remaining = offsets.iterator
    while (full && !failed && rows < total && remaining.hasNext) {
      val offset = remaining.next()
      ask(SliceQuery(q, facets, offset, cap.pageLimit, sort)) match {
        case Success(json) if searchGaveUp(json) =>
          logger.warn(s"$label: paging $what was abandoned by the tenant at offset $offset")
          failed = true
        case Success(json) =>
          val docs = docsOf(json)
          docs.foreach { doc =>
            recordIdOf(doc) match {
              case Some(id) =>
                ids.add(id)
                onDoc(id, doc)
              case None => shortfalls.add(s"$what returned a row with no record id")
            }
          }
          rows = math.max(rows, offset + docs.size)
          full = docs.size == cap.pageLimit
        case Failure(e) =>
          logger.warn(s"$label: paging $what failed at offset $offset (${messageOf(e)})")
          failed = true
      }
    }
    (rows, failed)
  }

  /** Reads a slice, and says so if it could not be read in full.
    *
    * One pass in the tenant's own order reads every row of a slice that fits
    * under the ceiling. A slice that does not fit -- it could not be cut -- or
    * whose pass was broken off by a failed request is paged again in other
    * orders, which reach different rows. A pass that simply ran out of rows
    * before the count is not: the tenant has no more to give in any order.
    *
    * @param residue rows of this slice that no narrower slice reaches, when
    *                it is being read only for those. Which of the records
    *                read are the ones wanted cannot then be told, so a slice
    *                too large for one query is reported whatever was read.
    */
  private def read(prefix: String, facets: Seq[String], total: Int, what: String, residue: Option[Int] = None): Unit = {
    val (q, f) = target(prefix, facets)
    readQuery(q, f, total, what, residue)
  }

  private def readQuery(q: String, f: Seq[String], total: Int, what: String, residue: Option[Int] = None): Unit = {
    val ids = ConcurrentHashMap.newKeySet[String]()
    val (rows, failed) = page(q, f, total, None, ids, what)
    if (rows >= total) return
    if (total > cap.ceiling || failed)
      OtherOrders.iterator
        .takeWhile(_ => residue.isDefined || ids.size < total)
        .foreach(order => page(q, f, total, Some(order), ids, what))
    residue match {
      case Some(rest) if total > cap.ceiling =>
        shortfalls.add(
          s"$what: $rest of its $total row(s) are reached by no next character; " +
            s"paged it ${OtherOrders.size + 1} ways and read ${ids.size} record(s), which may not include all of them"
        )
      case _ if ids.size < total =>
        shortfalls.add(s"$what: read ${ids.size} record(s) of $total row(s)")
      case _ => ()
    }
  }
}

object PrimoSlicePass {

  val MinYear = 0
  val MaxYear = 9999

  /** Longest title prefix cut to. Groups of records sharing dozens of leading
    * characters are real: MWDL has 3,370 titles beginning "georeferenced" in
    * one year, which a limit of 12 left two thirds unread.
    */
  val DefaultMaxPrefixLength = 60

  /** Share of a slice that the first characters of its titles must account
    * for before cutting it by title is worth doing. Real collections are well
    * above this; a tenant whose `begins_with` matches whole words is far below.
    */
  val MinFirstCharacterCover = 0.5

  /** How many times larger than the slice it narrows a title clause's count
    * must be before `begins_with` is taken not to be a prefix on the tenant.
    */
  val NotAPrefixFactor = 2

  /** A query for what `q` matches whose title begins with none of `prefixes`.
    * Primo reads a clause's trailing operator as joining it to the next one.
    */
  def withoutPrefixes(q: String, titleField: String, prefixes: Seq[String]): String =
    (q +: prefixes.map(PrimoIdDiscovery.titleClause(titleField, _))).mkString(",NOT;")

  /** Sort orders a slice is paged in when one pass did not read all of it. */
  val OtherOrders: Seq[String] = Seq("title", "author", "date_a", "date_d")

  private val DateFacet = PrimoIdDiscovery.RangeFacets("creationdate")

  def years(lo: Int, hi: Int): String = s"$DateFacet,include,[$lo TO $hi]"

  val Dated: String = years(MinYear, MaxYear)
  val Undated: String = s"$DateFacet,exclude,[$MinYear TO $MaxYear]"

  /** Whether two parts account for a whole, allowing for a collection that
    * moved by a record or two between the three requests that counted them.
    */
  def accountsFor(parts: Int, whole: Int): Boolean =
    math.abs(parts.toLong - whole) <= math.max(1L, whole / 1000L)
}
