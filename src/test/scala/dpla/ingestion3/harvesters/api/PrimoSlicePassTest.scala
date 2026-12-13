package dpla.ingestion3.harvesters.api

import org.json4s.JsonAST.JValue
import org.json4s.jackson.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

class PrimoSlicePassTest extends AnyFlatSpec with Matchers {

  private case class Rec(id: String, title: String, year: Option[Int])

  /** A tenant small enough to hold in memory, answering the way Primo VE does:
    * `begins_with` is a character prefix on the lower-cased title, creation
    * date filters as a range, and nothing past the paging ceiling is served.
    *
    * @param prefixIsWord `begins_with` matches a whole first word instead, as
    *                     it does on some tenants
    * @param datesIndexed false for a tenant whose date filters match nothing,
    *                     so that dated and undated do not make up the whole
    */
  private class Tenant(
      records: Seq[Rec],
      cap: Cap,
      prefixIsWord: Boolean = false,
      datesIndexed: Boolean = true,
      // every dated record matches every range of years, whatever its date
      rangesIgnored: Boolean = false,
      // a query of several clauses is an error
      notRefused: Boolean = false,
      // only the first clause of a query is applied
      notIgnored: Boolean = false
  ) {
    val requests = new AtomicInteger(0)
    val asked = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    private val Range = """facet_searchcreationdate,(include|exclude),\[(\d+) TO (\d+)\]""".r

    private def clause(r: Rec, c: String): Boolean = c.split(",", 3) match {
      case Array("title", "begins_with", p) =>
        if (prefixIsWord) r.title.toLowerCase.split(" ").headOption.contains(p)
        else r.title.toLowerCase.startsWith(p)
      case _ => true
    }

    private def matches(r: Rec, q: String, facets: Seq[String]): Boolean = {
      // `a,NOT;b,NOT;c` is a, and neither b nor c.
      val first +: others = q.split(",NOT;").toSeq
      val byQuery = clause(r, first) && (notIgnored || !others.exists(clause(r, _)))
      byQuery && facets.forall {
        case Range(_, _, _) if !datesIndexed => false
        case Range("include", _, _) if rangesIgnored => r.year.isDefined
        case Range("include", lo, hi) => r.year.exists(y => y >= lo.toInt && y <= hi.toInt)
        case Range("exclude", _, _)   => r.year.isEmpty
        case _                        => true
      }
    }

    def search(query: SliceQuery): Try[JValue] = {
      requests.incrementAndGet()
      asked.add(query.q)
      if (notRefused && query.q.contains(";")) return Failure(new RuntimeException("Code: 400\nMessage: bad query"))
      if (query.offset + query.limit > cap.ceiling && query.limit > 1)
        return Failure(new RuntimeException("Code: 403\nMessage: offset exceeded"))
      val hits = records.filter(matches(_, query.q, query.facets))
      val ordered = query.sort match {
        case None            => hits.sortBy(_.id)
        case Some("title")   => hits.sortBy(r => (r.title, r.id))
        case Some("date_a")  => hits.sortBy(r => (r.year.getOrElse(0), r.id))
        case Some(_)         => hits.sortBy(_.id).reverse
      }
      val docs = ordered.slice(query.offset, query.offset + query.limit)
      Success(parse(s"""{"info":{"total":${hits.size}},"docs":[${docs
          .map(r => s"""{"pnx":{"control":{"recordid":["${r.id}"]}}}""")
          .mkString(",")}]}"""))
    }
  }

  private val noRows: Try[JValue] = Success(parse("""{"info":{"total":0},"docs":[]}"""))

  private val cap = Cap(maxOffset = 40, pageLimit = 10) // one query reaches 50 records

  private def run(
      records: Seq[Rec],
      tenant: Option[Tenant] = None,
      workers: Int = 4,
      titleCuts: Boolean = true
  ): (Set[String], SlicePassResult, Tenant) = {
    val t = tenant.getOrElse(new Tenant(records, cap))
    val read = ConcurrentHashMap.newKeySet[String]()
    val result = new PrimoSlicePass(
      baseQuery = "any,contains,**",
      baseFacets = Seq.empty,
      cap = cap,
      workers = workers,
      search = t.search,
      onDoc = (id, _) => read.add(id),
      titleCuts = titleCuts
    ).run()
    (read.asScala.toSet, result, t)
  }

  private def ids(records: Seq[Rec]): Set[String] = records.map(_.id).toSet

  private val words = Seq("accident", "bridge", "canyon", "dam", "eagle", "farm", "garden", "harbor", "mine", "river")

  "A slicing pass" should "page a set that fits under the ceiling in one go" in {
    val records = (1 to 37).map(i => Rec(f"r$i%03d", s"photo $i", Some(1950)))
    val (read, result, tenant) = run(records)
    read shouldBe ids(records)
    result.complete shouldBe true
    result.published shouldBe Some(37)
    // one count, then four pages
    tenant.requests.get() shouldBe 5
  }

  it should "cut by year, then by title, and read every record" in {
    // 1900-1909 hold 20 each; 1910 holds 600, far above what one query reaches.
    val small = for (y <- 1900 to 1909; i <- 1 to 20) yield Rec(s"s$y-$i", s"${words(i % 10)} view $i", Some(y))
    val big = (1 to 600).map(i => Rec(f"b$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} no $i", Some(1910)))
    val records = small ++ big
    val (read, result, _) = run(records)
    read shouldBe ids(records)
    result.shortfalls shouldBe Seq.empty
    result.supported shouldBe true
  }

  it should "read records that carry no date" in {
    val dated = (1 to 80).map(i => Rec(s"d$i", s"${words(i % 10)} $i", Some(1900 + i % 40)))
    val undated = (1 to 300).map(i => Rec(s"u$i", s"${words(i % 10)} ${words((i / 10) % 10)} $i", None))
    val (read, result, _) = run(dated ++ undated)
    read shouldBe ids(dated ++ undated)
    result.complete shouldBe true
  }

  it should "follow titles that share dozens of leading characters" in {
    // The case that a depth limit of 12 left two thirds unread.
    val records = (1 to 400).map(i => Rec(f"g$i%04d", f"georeferenced aerial photograph sheet $i%04d", Some(2013)))
    val (read, result, _) = run(records)
    read shouldBe ids(records)
    result.complete shouldBe true
  }

  it should "cut on the character after a space" in {
    val records = (1 to 300).map(i => Rec(f"h$i%04d", s"hunter ${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1970)))
    val (read, result, _) = run(records)
    read shouldBe ids(records)
    result.complete shouldBe true
  }

  it should "report a group of identical titles it cannot read in full, and keep what it reached" in {
    val same = (1 to 130).map(i => Rec(f"x$i%04d", "fischer assay data", Some(2008)))
    val (read, result, _) = run(same)
    // Two orders that differ reach the first fifty and the last fifty.
    read.size should be >= 100
    read.size should be < 130
    result.supported shouldBe true
    result.complete shouldBe false
    result.shortfalls.mkString should include("fischer assay data")
  }

  it should "not report a small group of identical titles that one query reads" in {
    val same = (1 to 45).map(i => Rec(f"x$i%04d", "huntington power plant", Some(2008)))
    val other = (1 to 200).map(i => Rec(f"o$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(2008)))
    val (read, result, _) = run(same ++ other)
    read shouldBe ids(same ++ other)
    result.complete shouldBe true
  }

  it should "read a title that ends where others go on" in {
    // "dam" is a whole title and a prefix of "dam construction ...".
    val exact = (1 to 30).map(i => Rec(f"e$i%04d", "dam", Some(1947)))
    val longer = (1 to 200).map(i => Rec(f"l$i%04d", s"dam ${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1947)))
    val (read, _, _) = run(exact ++ longer)
    read shouldBe ids(exact ++ longer)
  }

  // 300 titles under "b", of which 20 go on with "&": Primo drops the "&"
  // from a query, so they are under no longer prefix.
  private val plain = (1 to 280).map(i => Rec(f"p$i%04d", s"b${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1947)))
  private val odd = (1 to 20).map(i => Rec(f"o$i%04d", s"b&b diner, image $i", Some(1947)))

  it should "read titles that go on with punctuation, which no prefix can ask for" in {
    val (read, result, tenant) = run(plain ++ odd)
    read shouldBe ids(plain ++ odd)
    result.complete shouldBe true
    // The 20 are read by one query for them alone, not by paging all 300.
    tenant.asked.asScala.count(q => q.startsWith("title,begins_with,b,NOT;")) shouldBe 3
  }

  it should "read titles that begin with no letter or digit" in {
    val worded = (1 to 280).map(i => Rec(f"w$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", None))
    val quoted = (1 to 20).map(i => Rec(f"q$i%04d", s"“ye olde budget” $i", None))
    val (read, result, tenant) = run(worded ++ quoted)
    read shouldBe ids(worded ++ quoted)
    result.complete shouldBe true
    tenant.asked.asScala.exists(_.startsWith("any,contains,**,NOT;title,begins_with,a,NOT;")) shouldBe true
  }

  it should "page the whole slice where the tenant refuses a query with NOT, and say so" in {
    for (tenant <- Seq(new Tenant(plain ++ odd, cap, notRefused = true), new Tenant(plain ++ odd, cap, notIgnored = true))) {
      val (_, result, _) = run(plain ++ odd, tenant = Some(tenant))
      result.shortfalls.exists(_.contains("reached by no next character")) shouldBe true
    }
  }

  it should "read a prefix that counted zero both times, in what is left of the slice" in {
    val quiet = (1 to 20).map(i => Rec(f"q$i%04d", s"bq$i", Some(1947)))
    // A tenant that always answers zero when "bq" is counted on its own.
    val deaf = new Tenant(plain ++ quiet, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.q == "title,begins_with,bq") noRows
        else super.search(query)
    }
    val (read, result, _) = run(plain ++ quiet, tenant = Some(deaf))
    read shouldBe ids(plain ++ quiet)
    result.complete shouldBe true
  }

  it should "go on asking with NOT after a slice in which no longer prefix held anything" in {
    // Every title under "a" goes on with "&", so nothing is cut from it and
    // the query for what is left would be the slice itself. That says
    // nothing about whether the tenant narrows by NOT.
    val allOdd = (1 to 300).map(i => Rec(f"a$i%04d", s"a&a no $i", Some(1947)))
    val (read, _, tenant) = run(allOdd ++ plain ++ odd, workers = 1)
    ids(plain ++ odd).subsetOf(read) shouldBe true
    tenant.asked.asScala.exists(isLeftOf("b")) shouldBe true
  }

  // One title under "ab" and 299 that go on with "&". With one worker,
  // what is left of "a" is read before what is left of "b", so that a wrong
  // conclusion drawn from "a" shows in how "b" is then read.
  private val grown =
    Rec("g0000", "able car", Some(1947)) +: (1 to 299).map(i => Rec(f"g$i%04d", s"a&a no $i", Some(1947)))

  private def isLeftOf(prefix: String)(q: String): Boolean = q.startsWith(s"title,begins_with,$prefix,NOT;")

  /** Where in the order of requests the first query for what is left of a
    * prefix came; -1 if there was none.
    */
  private def firstLeftOf(tenant: Tenant, prefix: String): Int =
    tenant.asked.asScala.toSeq.indexWhere(isLeftOf(prefix))

  it should "not take a slice that grew for a tenant that ignores NOT" in {
    // The slice is counted a record short the first time, as if one arrived
    // afterwards, so what is left of it comes to as many rows as the slice
    // was counted at.
    val records = grown ++ plain ++ odd
    val growing = new Tenant(records, cap) {
      private val counted = new AtomicBoolean(false)
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.q == "title,begins_with,a" && counted.compareAndSet(false, true))
          Success(parse("""{"info":{"total":299},"docs":[]}"""))
        else super.search(query)
    }
    val (read, _, tenant) = run(records, tenant = Some(growing), workers = 1)
    ids(plain ++ odd).subsetOf(read) shouldBe true
    tenant.asked.asScala.count(isLeftOf("a")) should be > 1
    firstLeftOf(tenant, "b") should be > firstLeftOf(tenant, "a")
  }

  it should "ask for what is left of a slice even when it counts zero, and say so if nothing comes" in {
    def isLeft(query: SliceQuery) = isLeftOf("b")(query.q)
    // The count of what is left is always zero, but the rows are there.
    val miscounting = new Tenant(plain ++ odd, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && isLeft(query)) noRows else super.search(query)
    }
    val (read, result, _) = run(plain ++ odd, tenant = Some(miscounting))
    read shouldBe ids(plain ++ odd)
    result.complete shouldBe true
    // Nothing comes at all: the 20 rows the parts fall short by are reported.
    val silent = new Tenant(plain ++ odd, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (isLeft(query)) noRows else super.search(query)
    }
    val (_, short, _) = run(plain ++ odd, tenant = Some(silent))
    short.shortfalls.exists(_.contains("counted zero twice where the parts fall 20 row(s) short")) shouldBe true
  }

  it should "not take a slice that counted zero for a tenant that ignores NOT" in {
    val records = grown ++ plain ++ odd
    // "a" counts 299 at first, as if a record arrived afterwards, and then
    // zero both times it is counted again.
    class Flaky extends Tenant(records, cap) {
      val counts = new AtomicInteger(0)
      // how many requests had been made when "a" was last counted
      @volatile var lastCountedAt = -1
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.q == "title,begins_with,a") {
          lastCountedAt = asked.size
          if (counts.incrementAndGet() == 1) Success(parse("""{"info":{"total":299},"docs":[]}""")) else noRows
        } else super.search(query)
    }
    val flaky = new Flaky
    val (read, _, _) = run(records, tenant = Some(flaky), workers = 1)
    ids(plain ++ odd).subsetOf(read) shouldBe true
    // Both recounts come before "b" is asked.
    flaky.counts.get() shouldBe 3
    firstLeftOf(flaky, "b") should be >= flaky.lastCountedAt
  }

  it should "cut by title alone when dates do not account for the set" in {
    // Dated plus undated must make the whole. Here neither filter matches
    // anything, as on a tenant whose date index is partial or absent.
    val records = (1 to 300).map(i => Rec(f"p$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1950)))
    val tenant = new Tenant(records, cap, datesIndexed = false)
    val (read, result, _) = run(records, Some(tenant))
    read shouldBe ids(records)
    result.complete shouldBe true
  }

  it should "stop bisecting years that do not divide the set, and cut by title instead" in {
    // Without this the two halves of every range are each the whole set, and
    // the bisection doubles its work at every level down to single years.
    val records = (1 to 300).map(i => Rec(f"y$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1900 + i % 50)))
    val tenant = new Tenant(records, cap, rangesIgnored = true)
    val (read, result, _) = run(records, Some(tenant))
    read shouldBe ids(records)
    result.complete shouldBe true
    tenant.requests.get() should be < 400
  }

  it should "not page a short slice again in other orders when the tenant simply has no more rows" in {
    // The count says 60 and only 37 rows are served: no order can reach more,
    // so the slice is reported after one pass and not paged four more times.
    val records = (1 to 37).map(i => Rec(f"r$i%03d", s"photo $i", Some(1950)))
    val tenant = new Tenant(records, Cap(40, 10)) {
      override def search(query: SliceQuery): Try[JValue] = super.search(query).map { json =>
        json.transformField { case ("total", _) => "total" -> org.json4s.JsonAST.JInt(45) }
      }
    }
    val (read, result, _) = run(records, Some(tenant))
    read shouldBe ids(records)
    result.shortfalls.mkString should include("read 37 record(s) of 45 row(s)")
    tenant.requests.get() shouldBe 5 // one count, four pages
  }

  it should "not give up on title cuts because a collection grew by a record mid-run" in {
    // The slice was counted at 300; by the time its parts are counted there
    // is one more record under "a". That is growth, not a broken prefix.
    val records = (1 to 300).map(i => Rec(f"a$i%04d", s"accident ${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1955)))
    val late = Rec("a9999", "accident late arrival", Some(1955))
    val tenant = new Tenant(records :+ late, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (!query.q.startsWith("title,") && query.limit == 1) new Tenant(records, cap).search(query)
        else super.search(query)
    }
    val (read, result, _) = run(records :+ late, Some(tenant))
    read shouldBe ids(records :+ late)
    result.supported shouldBe true
  }

  it should "recognise a tenant where begins_with is not a prefix, and read nothing" in {
    // Getty's older Primo: no usable dates, and no real title prefix.
    val records = (1 to 400).map(i => Rec(f"w$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", None))
    val tenant = new Tenant(records, cap, prefixIsWord = true, datesIndexed = false)
    val (read, result, _) = run(records, Some(tenant))
    result.supported shouldBe false
    result.unsupported.get should include("title prefixes do not divide")
    read shouldBe Set.empty
  }

  it should "read what dates alone reach where titles cannot be cut, and report the rest" in {
    val small = for (y <- 1900 to 1904; i <- 1 to 30) yield Rec(s"s$y-$i", s"${words(i % 10)} $i", Some(y))
    val big = (1 to 200).map(i => Rec(f"b$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1910)))
    val (read, result, _) = run(small ++ big, Some(new Tenant(small ++ big, cap, prefixIsWord = true)))
    ids(small).subsetOf(read) shouldBe true
    result.supported shouldBe true
    result.complete shouldBe false
    result.shortfalls.mkString should include("dated 1910")
  }

  it should "cut by date only when a title clause would leave the hub's set" in {
    // 1900-1904 fit in one query each; 1910 does not, and may not be cut by
    // title, so it is read as far as one query reaches and reported.
    val small = for (y <- 1900 to 1904; i <- 1 to 30) yield Rec(s"s$y-$i", s"${words(i % 10)} $i", Some(y))
    val big = (1 to 200).map(i => Rec(f"b$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1910)))
    val tenant = new Tenant(small ++ big, cap)
    val (read, result, _) = run(small ++ big, Some(tenant), titleCuts = false)
    ids(small).subsetOf(read) shouldBe true
    result.supported shouldBe true
    result.shortfalls.mkString should include("dated 1910")
    tenant.asked.asScala.exists(_.startsWith("title,")) shouldBe false
  }

  it should "say it cannot slice at all when dates do not divide the set and titles may not" in {
    val records = (1 to 300).map(i => Rec(f"p$i%04d", s"${words(i % 10)} $i", Some(1950)))
    val tenant = new Tenant(records, cap, datesIndexed = false)
    val (read, result, _) = run(records, Some(tenant), titleCuts = false)
    result.supported shouldBe false
    read shouldBe Set.empty
    tenant.asked.asScala.exists(_.startsWith("title,")) shouldBe false
  }

  it should "not take a count of none for an empty set read in full" in {
    // What a tenant that gives up on the base query reports, with a 200.
    a[BaseQueryUnanswered] should be thrownBy run(Seq.empty)
  }

  it should "read the half of a range it could count when the other half could not be" in {
    val records = for (y <- 1900 to 1907; i <- 1 to 20) yield Rec(s"h$y-$i", s"${words(i % 10)} $i", Some(y))
    val inner = new Tenant(records, cap)
    val failing = new Tenant(records, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.facets.exists(_.contains("TO 9999]")) && !query.facets.exists(_.contains("[0 TO")))
          Failure(new RuntimeException("timed out"))
        else inner.search(query)
    }
    val (read, result, _) = run(records, Some(failing))
    read.nonEmpty shouldBe true
    result.complete shouldBe false
    result.shortfalls.mkString should include("could not be counted")
  }

  it should "not read a search the tenant abandoned as a range with nothing in it" in {
    // A 200 with a total of 0, told from "nothing matched" by its local count.
    val records = for (y <- 1900 to 1907; i <- 1 to 20) yield Rec(s"g$y-$i", s"${words(i % 10)} $i", Some(y))
    val inner = new Tenant(records, cap)
    val abandoning = new Tenant(records, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.facets.exists(_.contains("TO 9999]")) && !query.facets.exists(_.contains("[0 TO")))
          Success(parse("""{"info":{"totalResultsLocal":-1,"total":0},"docs":[]}"""))
        else inner.search(query)
    }
    val (_, result, _) = run(records, Some(abandoning))
    result.complete shouldBe false
    result.shortfalls.mkString should include("could not be counted")
  }

  it should "not take an abandoned page for the end of a slice's rows" in {
    // The slice fits under the ceiling, so it is read in other orders only if
    // its first pass is known to have been broken off. Read as an empty page,
    // the abandoned one would end the pass with nothing read and no retry.
    val records = (1 to 30).map(i => Rec(f"p$i%03d", s"${words(i % 10)} $i", Some(1950)))
    val inner = new Tenant(records, cap)
    val abandoning = new Tenant(records, cap) {
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit > 1 && query.sort.isEmpty)
          Success(parse("""{"info":{"totalResultsLocal":-1,"total":0},"docs":[]}"""))
        else inner.search(query)
    }
    val (read, result, _) = run(records, Some(abandoning))
    read shouldBe records.map(_.id).toSet
    result.complete shouldBe true
  }

  it should "ask again for a prefix that counted zero when the parts fall short" in {
    val records = (1 to 300).map(i => Rec(f"z$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1970)))
    // A tenant that answers zero the first time each "r..." prefix is counted.
    val flaky = new Tenant(records, cap) {
      private val counted = ConcurrentHashMap.newKeySet[String]()
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.q.startsWith("title,begins_with,r") && counted.add(query.q))
          noRows
        else super.search(query)
    }
    val (read, result, _) = run(records, tenant = Some(flaky))
    read shouldBe ids(records)
    result.shortfalls shouldBe Seq.empty
  }

  it should "ask again before deciding that title prefixes do not divide the set" in {
    // No usable dates, every title under "a", and "a" counts zero the first time.
    val records = (1 to 300).map(i => Rec(f"x$i%04d", s"accident ${words(i % 10)} ${words((i / 10) % 10)} $i", None))
    val flaky = new Tenant(records, cap, datesIndexed = false) {
      private val zeroed = new AtomicBoolean(false)
      override def search(query: SliceQuery): Try[JValue] =
        if (query.limit == 1 && query.q == "title,begins_with,a" && zeroed.compareAndSet(false, true))
          noRows
        else super.search(query)
    }
    val (read, result, _) = run(records, tenant = Some(flaky))
    result.supported shouldBe true
    read shouldBe ids(records)
  }

  it should "not ask again where the parts add up" in {
    val records = (1 to 300).map(i => Rec(f"y$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1970)))
    val counts = new ConcurrentHashMap[String, Integer]()
    val counting = new Tenant(records, cap) {
      override def search(query: SliceQuery): Try[JValue] = {
        if (query.limit == 1) counts.merge(query.q + query.facets.mkString("|"), 1, (a: Integer, b: Integer) => a + b)
        super.search(query)
      }
    }
    val (read, _, _) = run(records, tenant = Some(counting))
    read shouldBe ids(records)
    counts.values.asScala.map(_.toInt).max shouldBe 1
  }

  it should "stop outright when a request throws" in {
    val records = (1 to 400).map(i => Rec(f"q$i%04d", s"${words(i % 10)} ${words((i / 10) % 10)} $i", Some(1900 + i % 3)))
    val inner = new Tenant(records, cap)
    val made = new AtomicInteger(0)
    val pass = new PrimoSlicePass(
      "any,contains,**",
      Seq.empty,
      cap,
      workers = 3,
      search = q =>
        if (made.incrementAndGet() > 20) throw new PrimoQuotaReserveReached("the reserve is reached")
        else inner.search(q),
      onDoc = (_, _) => ()
    )
    (the[PrimoQuotaReserveReached] thrownBy pass.run()).getMessage should include("reserve")
    // The workers stop taking slices; they do not run the whole set down first.
    made.get() should be < 60
  }

  it should "report a slice the tenant would not serve, and go on with the rest" in {
    val records = (1 to 120).map(i => Rec(f"f$i%04d", s"${words(i % 10)} $i", Some(1900 + i % 4)))
    val inner = new Tenant(records, cap)
    val (read, result, _) = {
      val failing = new Tenant(records, cap) {
        override def search(query: SliceQuery): Try[JValue] =
          if (query.limit > 1 && query.facets.exists(_.contains("[1902 TO 1902]"))) Failure(new RuntimeException("timed out"))
          else inner.search(query)
      }
      run(records, Some(failing))
    }
    read shouldBe ids(records.filter(_.year.get != 1902))
    result.complete shouldBe false
    result.shortfalls.mkString should include("1902")
  }

  "accountsFor" should "allow a large set to move by a few records between counts" in {
    PrimoSlicePass.accountsFor(615342, 615342) shouldBe true
    PrimoSlicePass.accountsFor(615300, 615342) shouldBe true
    PrimoSlicePass.accountsFor(21831, 101481) shouldBe false
    PrimoSlicePass.accountsFor(11, 10) shouldBe true
    PrimoSlicePass.accountsFor(13, 10) shouldBe false
  }

  "The date facets" should "be the ones Primo filters creation date on" in {
    PrimoSlicePass.years(1956, 1958) shouldBe "facet_searchcreationdate,include,[1956 TO 1958]"
    PrimoSlicePass.Undated shouldBe "facet_searchcreationdate,exclude,[0 TO 9999]"
  }
}
