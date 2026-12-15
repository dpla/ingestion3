package dpla.ingestion3.harvesters.api

import org.json4s.jackson.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.LocalDate

class PrimoIdDiscoveryTest extends AnyFlatSpec with Matchers {

  import PrimoIdDiscovery._

  // -- config parsing ---------------------------------------------------------

  "splitList" should "trim entries and drop blanks" in {
    splitList(" a , b ,, c ") shouldBe Seq("a", "b", "c")
  }

  it should "return empty for null or blank input" in {
    splitList(null) shouldBe Seq.empty
    splitList("") shouldBe Seq.empty
    splitList("  ,  ") shouldBe Seq.empty
  }

  "splitChars" should "split a charset into single-character prefixes" in {
    splitChars("abc0") shouldBe Seq("a", "b", "c", "0")
  }

  it should "tolerate null" in {
    splitChars(null) shouldBe Seq.empty
  }

  // -- tenant ----------------------------------------------------------------

  private def tenantConf(
      query: Option[String] = Some("facet_local5,exact,DPLA"),
      viewParams: Option[String] = Some("vid=DPLA,tab=dpla,scope=DPLA"),
      apiKey: Option[String] = Some("KEY"),
      discovery: dpla.ingestion3.confs.Discovery = dpla.ingestion3.confs.Discovery()
  ) = dpla.ingestion3.confs.i3Conf(harvest =
    dpla.ingestion3.confs.Harvest(query = query, apiKey = apiKey, discovery = discovery.copy(viewParams = viewParams))
  )

  "PrimoTenant.from" should "need only a view, a key and a base query" in {
    val t = PrimoTenant.from("getty", tenantConf())
    t.endpoint shouldBe DefaultEndpoint
    t.viewParams shouldBe Seq("vid" -> "DPLA", "tab" -> "dpla", "scope" -> "DPLA")
    t.apiKey shouldBe "KEY"
    t.baseQuery shouldBe "facet_local5,exact,DPLA"
    t.baseFacets shouldBe Seq.empty
  }

  it should "refuse a hub with no view or no key" in {
    // Without a view every request would hit the tenant's default view --
    // somebody else's records, returned without an error.
    (the[RuntimeException] thrownBy PrimoTenant.from("x", tenantConf(viewParams = None))).getMessage should include("viewParams")
    (the[RuntimeException] thrownBy PrimoTenant.from("x", tenantConf(apiKey = None))).getMessage should include("API key")
  }

  it should "take a hub with no base query to publish its whole view" in {
    val t = PrimoTenant.from("x", tenantConf(query = None))
    t.baseQuery shouldBe "any,contains,**"
    t.wholeViewUnsettled shouldBe true
    t.titleCutsStayInSet shouldBe true
    PrimoTenant.from("x", tenantConf()).wholeViewUnsettled shouldBe false
    WholeViewQueries.foreach(q => selectsWholeView(q) shouldBe true)
  }

  // -- whole-view query ------------------------------------------------------

  private val wholeView = PrimoTenant.from("mwdl", tenantConf(query = None))

  /** Settles `wholeView` against a tenant that answers each query as given,
    * and returns the result with the queries asked and the warnings raised.
    */
  private def settle(answers: Map[String, scala.util.Try[org.json4s.JValue]], tenant: PrimoTenant = wholeView) = {
    val asked = scala.collection.mutable.Buffer.empty[String]
    val warnings = scala.collection.mutable.Buffer.empty[String]
    val search = (url: java.net.URL) => {
      val q = java.net.URLDecoder.decode(url.getQuery.split("&").find(_.startsWith("q=")).get.drop(2), "UTF-8")
      asked += q
      answers(q)
    }
    (tenant.settled("mwdl", search, warnings += _), asked.toSeq, warnings.toSeq)
  }

  private def counted(total: Int) = scala.util.Success(parse(s"""{"info":{"totalResultsLocal":$total,"total":$total}}"""))

  "PrimoTenant.settled" should "keep the all-fields query where the tenant answers it" in {
    val (t, asked, warnings) = settle(Map("any,contains,**" -> counted(140060)))
    t.baseQuery shouldBe "any,contains,**"
    t.wholeViewUnsettled shouldBe false
    asked shouldBe Seq("any,contains,**")
    warnings shouldBe empty
  }

  it should "move to the title field when the tenant abandons the all-fields query, and say so" in {
    val (t, asked, warnings) =
      settle(Map("any,contains,**" -> scala.util.Success(abandoned), "title,contains,**" -> counted(975742)))
    t.baseQuery shouldBe "title,contains,**"
    t.wholeViewUnsettled shouldBe false
    asked shouldBe Seq("any,contains,**", "title,contains,**")
    warnings should have size 1
    warnings.head should include("MWDL WHOLE VIEW READ AS title,contains,**")
    warnings.head should include("any,contains,**")
  }

  it should "not read a request that failed as the tenant refusing the query" in {
    // A timeout says nothing about which query the tenant answers. Moving on
    // would shrink the set to titled records over a network fault.
    val (t, asked, _) = settle(Map("any,contains,**" -> scala.util.Failure(new RuntimeException("timed out"))))
    t shouldBe wholeView
    asked shouldBe Seq("any,contains,**")
  }

  it should "stop the run when the tenant answers every query with none" in {
    // Not left for the published-total check: if that check's own request
    // then failed, the zero seen here would be gone and the run would go on.
    a[BaseQueryUnanswered] should be thrownBy
      settle(Map("any,contains,**" -> scala.util.Success(abandoned), "title,contains,**" -> scala.util.Success(nothingFound)))
  }

  it should "stop the run when a none is followed by a request that fails, or by an answer with no count" in {
    // The none stands until a count takes it back. Returned unsettled, the
    // tenant would carry no trace of it, and a later check whose own request
    // failed would let the run go on, and discovery record itself complete.
    Seq(scala.util.Failure(new RuntimeException("timed out")), scala.util.Success(parse("""{"docs":[]}"""))).foreach { second =>
      a[BaseQueryUnanswered] should be thrownBy
        settle(Map("any,contains,**" -> scala.util.Success(abandoned), "title,contains,**" -> second))
    }
  }

  it should "ask nothing of a hub that sets its own base query" in {
    val getty = PrimoTenant.from("getty", tenantConf())
    val (t, asked, _) = settle(Map.empty, getty)
    t shouldBe getty
    asked shouldBe empty
  }

  it should "give discovery and the harvester the same answer when discovery overrides are set" in {
    // One resolver, so the tally check cannot count a different set than
    // discovery searches.
    val t = PrimoTenant.from(
      "x",
      tenantConf(discovery = dpla.ingestion3.confs.Discovery(
        query = Some("any,contains,**"), apiKey = Some("OTHER"), partitionBaseFacets = Some("facet_local5,include,DPLA")
      ))
    )
    t.baseQuery shouldBe "any,contains,**"
    t.apiKey shouldBe "OTHER"
    t.baseFacets shouldBe Seq("facet_local5,include,DPLA")
  }

  "PrimoTenant.searchUrl" should "carry the view, query, paging and key, encoded once" in {
    val url = PrimoTenant.from("getty", tenantConf()).searchUrl("rid,exact,A&b", Seq.empty, 0, 1).toString
    url should include("vid=DPLA")
    url should include("q=rid%2Cexact%2CA%26b")
    url should include("offset=0")
    url should include("limit=1")
    url should include("apikey=KEY")
    url should not include "%252C"
    url should not include "multiFacets"
  }

  it should "join several facet clauses the way Primo expects" in {
    val url = PrimoTenant.from("getty", tenantConf())
      .searchUrl("any,contains,x", Seq("facet_a,include,1", "facet_b,include,2"), 100, 50).toString
    url should include("multiFacets=facet_a%2Cinclude%2C1%7C%2C%7Cfacet_b%2Cinclude%2C2")
    url should include("offset=100")
  }

  it should "add the hub's always-applied facets to every request" in {
    // MWDL leaves three sources out of what it gives DPLA, and its API has no
    // `q` form for a source. The count of the whole set is a request with no
    // facets of its own, so it has to carry them too or the tally is checked
    // against records the harvest never reads.
    val excluded = "facet_data_source,exclude,A|,|facet_data_source,exclude,B"
    val t = PrimoTenant.from(
      "mwdl",
      tenantConf(query = Some("any,contains,**"), discovery = dpla.ingestion3.confs.Discovery(alwaysFacets = Some(excluded)))
    )
    t.alwaysFacets shouldBe Seq("facet_data_source,exclude,A", "facet_data_source,exclude,B")
    t.titleCutsStayInSet shouldBe true
    val both = "facet_data_source%2Cexclude%2CA%7C%2C%7Cfacet_data_source%2Cexclude%2CB"
    t.searchUrl("any,contains,**", Seq.empty, 0, 1).toString should include(s"multiFacets=$both")
    t.searchUrl("title,begins_with,a", Seq("facet_x,include,1"), 0, 1).toString should
      include(s"multiFacets=facet_x%2Cinclude%2C1%7C%2C%7C$both")
  }

  "number" should "name the key when a setting is not a number" in {
    number("x", Some("2"), "discovery.restSeconds", 1.0)(_.toDouble) shouldBe 2.0
    number("x", None, "discovery.restSeconds", 1.0)(_.toDouble) shouldBe 1.0
    (the[RuntimeException] thrownBy number("x", Some("fast"), "discovery.restSeconds", 1.0)(_.toDouble)).getMessage should
      include("harvest.discovery.restSeconds")
  }

  "parseIdFile" should "read one id per line, ignoring blanks, whitespace and comments" in {
    parseIdFile(Iterator("# seed generated 2026-09-12", "", "  A  ", "   ", "B")) shouldBe Seq("A", "B")
    parseIdFile(Iterator.empty) shouldBe Seq.empty
  }

  it should "deduplicate while preserving order" in {
    // Looking a duplicate up again is pure waste against a partner's endpoint.
    parseIdFile(Iterator("A", "B", "A", "C", "B")) shouldBe Seq("A", "B", "C")
  }

  "splitFacets" should "keep a facet clause whole" in {
    // A clause contains commas. Splitting on them turns one clause into three
    // fragments, and the query built from those silently matches nothing.
    splitFacets("facet_local5,include,DPLA") shouldBe Seq("facet_local5,include,DPLA")
  }

  it should "separate several clauses on Primo's own join" in {
    splitFacets("facet_local5,include,DPLA|,|facet_tlevel,include,online_resources") shouldBe
      Seq("facet_local5,include,DPLA", "facet_tlevel,include,online_resources")
  }

  it should "return empty for null or blank input" in {
    splitFacets(null) shouldBe Seq.empty
    splitFacets("  ") shouldBe Seq.empty
  }

  "parseViewParams" should "parse key=value pairs" in {
    parseViewParams("vid=DPLA,tab=dpla,scope=DPLA") shouldBe
      Seq("vid" -> "DPLA", "tab" -> "dpla", "scope" -> "DPLA")
  }

  it should "keep values containing an equals sign" in {
    parseViewParams("q=a=b") shouldBe Seq("q" -> "a=b")
  }

  it should "drop entries with no key" in {
    parseViewParams("=DPLA,vid=X") shouldBe Seq("vid" -> "X")
  }

  it should "return empty for blank input" in {
    parseViewParams("") shouldBe Seq.empty
  }

  // -- windows ----------------------------------------------------------------

  "windowDays" should "read the leading integer" in {
    windowDays("90 days back") shouldBe Some(90L)
    windowDays("07 days back") shouldBe Some(7L)
    windowDays("1 day back") shouldBe Some(1L)
  }

  it should "tolerate surrounding whitespace" in {
    windowDays("  30 days back  ") shouldBe Some(30L)
  }

  it should "return None for values it cannot read" in {
    windowDays("last quarter") shouldBe None
    windowDays("") shouldBe None
    windowDays(null) shouldBe None
  }

  "widestWindow" should "pick the window reaching furthest back" in {
    widestWindow(Seq("07 days back", "90 days back", "30 days back")) shouldBe
      Some("90 days back")
  }

  it should "ignore values it cannot parse rather than let them win" in {
    widestWindow(Seq("07 days back", "whenever", "30 days back")) shouldBe
      Some("30 days back")
  }

  it should "fall back to the first entry when none parse" in {
    widestWindow(Seq("whenever", "someday")) shouldBe Some("whenever")
  }

  it should "return None for an empty list" in {
    widestWindow(Seq.empty) shouldBe None
    widestWindow(null) shouldBe None
  }

  // -- paging -----------------------------------------------------------------

  "pageOffsets" should "step by the page limit and finish on the ceiling" in {
    // 0 -> 1000 -> 2000 would overshoot a 1999 cap and skip records 2000-2998,
    // which the ceiling page does reach.
    pageOffsets(1000, 1999) shouldBe Seq(0, 1000, 1999)
  }

  it should "produce an exact sequence when the limit divides the ceiling" in {
    // Mississippi: offset + limit <= 500
    pageOffsets(100, 400) shouldBe Seq(0, 100, 200, 300, 400)
  }

  it should "never repeat an offset" in {
    // A repeated offset is what lets a paging loop re-issue one request forever
    // when the page at the ceiling comes back full.
    Seq((1000, 1999), (100, 400), (50, 50), (1000, 0), (7, 20)).foreach {
      case (limit, max) =>
        val offsets = pageOffsets(limit, max)
        withClue(s"limit=$limit max=$max -> $offsets: ") {
          offsets shouldBe offsets.distinct
          offsets shouldBe offsets.sorted
          offsets.last shouldBe max
        }
    }
  }

  it should "yield a single offset when the ceiling is zero" in {
    pageOffsets(100, 0) shouldBe Seq(0)
  }

  it should "reject a non-positive page limit rather than loop" in {
    an[IllegalArgumentException] should be thrownBy pageOffsets(0, 100)
    an[IllegalArgumentException] should be thrownBy pageOffsets(-1, 100)
  }

  "messageOf" should "fall back to toString when there is no message" in {
    messageOf(new RuntimeException("boom")) shouldBe "boom"
    messageOf(new RuntimeException()) should include("RuntimeException")
  }

  // -- response parsing -------------------------------------------------------

  "docsOf" should "return the docs array" in {
    docsOf(parse("""{"docs":[{"a":1},{"a":2}]}""")).size shouldBe 2
  }

  it should "return empty when docs is absent or not an array" in {
    docsOf(parse("""{"info":{"total":5}}""")) shouldBe Nil
    docsOf(parse("""{"docs":"nope"}""")) shouldBe Nil
  }

  "totalOf" should "read an integer total" in {
    totalOf(parse("""{"info":{"total":2438}}""")) shouldBe Some(2438)
  }

  it should "read a total delivered as a string" in {
    totalOf(parse("""{"info":{"total":"2438"}}""")) shouldBe Some(2438)
  }

  it should "return None when the total is missing" in {
    totalOf(parse("""{"docs":[]}""")) shouldBe None
    totalOf(parse("""{"info":{}}""")) shouldBe None
  }

  it should "return None rather than zero for an unreadable total" in {
    // A missing count must never be mistaken for an empty window: that would
    // silently report a complete run having asked for nothing.
    totalOf(parse("""{"info":{"total":"many"}}""")) shouldBe None
  }

  it should "refuse a negative, fractional or oversized total" in {
    totalOf(parse("""{"info":{"total":-1}}""")) shouldBe None
    totalOf(parse("""{"info":{"total":"-1"}}""")) shouldBe None
    totalOf(parse("""{"info":{"total":12.5}}""")) shouldBe None
    totalOf(parse("""{"info":{"total":4294967296}}""")) shouldBe None
  }

  it should "keep a genuine zero, and a whole number written as a decimal" in {
    totalOf(parse("""{"info":{"total":0}}""")) shouldBe Some(0)
    totalOf(parse("""{"info":{"total":12.0}}""")) shouldBe Some(12)
  }

  "recordIdOf" should "extract an id nested under control" in {
    val doc = parse("""{"pnx":{"control":{"recordid":["alma991014112361805566"]}}}""")
    recordIdOf(doc) shouldBe Some("alma991014112361805566")
  }

  it should "extract an id that is not wrapped in an array" in {
    val doc = parse("""{"pnx":{"control":{"recordid":"GETTY_ROSETTAIE10176553"}}}""")
    recordIdOf(doc) shouldBe Some("GETTY_ROSETTAIE10176553")
  }

  it should "return None when there is no recordid" in {
    recordIdOf(parse("""{"pnx":{"control":{}}}""")) shouldBe None
    recordIdOf(parse("""{}""")) shouldBe None
  }

  it should "treat an empty id as absent" in {
    recordIdOf(parse("""{"pnx":{"control":{"recordid":[""]}}}""")) shouldBe None
  }

  "idsFrom" should "collapse rows that carry the same record" in {
    // Primo groups related holdings, so one record can occupy several rows.
    // Verified live: `title,begins_with,q` returns info.total = 2 and two docs
    // that are the same record. Reading the smaller distinct count as a
    // shortfall would report phantom loss on essentially every slice.
    val docs = Seq(
      parse("""{"pnx":{"control":{"recordid":["alma991015110953105566"]}}}"""),
      parse("""{"pnx":{"control":{"recordid":["alma991015110953105566"]}}}""")
    )
    idsFrom(docs) shouldBe Seq("alma991015110953105566")
  }

  it should "preserve order and drop docs with no id" in {
    val docs = Seq(
      parse("""{"pnx":{"control":{"recordid":["b"]}}}"""),
      parse("""{"pnx":{"control":{}}}"""),
      parse("""{"pnx":{"control":{"recordid":["a"]}}}""")
    )
    idsFrom(docs) shouldBe Seq("b", "a")
  }

  it should "return empty for no docs" in {
    idsFrom(Seq.empty) shouldBe Seq.empty
  }

  // -- id files ---------------------------------------------------------------

  "parseIdFile" should "read ids, skipping blanks and comments" in {
    val lines = Iterator("# written by discovery", "", "  id1  ", "id2", "   ")
    parseIdFile(lines) shouldBe Seq("id1", "id2")
  }

  // -- the gap ----------------------------------------------------------------

  "gapWarning" should "stay silent when the window still covers the interval" in {
    gapWarning(Some(LocalDate.of(2026, 9, 11)), LocalDate.of(2026, 9, 18), Some(90L)) shouldBe None
  }

  it should "stay silent at exactly the window edge" in {
    gapWarning(Some(LocalDate.of(2026, 6, 20)), LocalDate.of(2026, 9, 18), Some(90L)) shouldBe None
  }

  it should "warn once the interval exceeds the window" in {
    val warning =
      gapWarning(Some(LocalDate.of(2026, 1, 1)), LocalDate.of(2026, 9, 18), Some(90L))
    warning should not be empty
    warning.get should include("2026-01-01")
    warning.get should include("260 days")
  }

  it should "name the span whose records are unrecoverable" in {
    val warning =
      gapWarning(Some(LocalDate.of(2026, 1, 1)), LocalDate.of(2026, 9, 18), Some(90L))
    // Everything between the last run and the far edge of the window is lost.
    warning.get should include("2026-06-20")
  }

  it should "warn when there is no previous run at all" in {
    val warning = gapWarning(None, LocalDate.of(2026, 9, 18), Some(90L))
    warning should not be empty
    warning.get should include("no previous discovery run")
  }

  // -- paging cap -------------------------------------------------------------

  "derivedCap" should "stay inside offset + limit <= depth" in {
    // The stricter of the two rules tenants apply, so it holds on either.
    Seq(2000, 1000, 500, 200, 100, 50, 10, 1).foreach { depth =>
      val cap = derivedCap(depth)
      cap.ceiling shouldBe depth
      cap.maxOffset should be >= 0
      cap.pageLimit should be >= 1
    }
  }

  it should "match the caps measured by hand on the guest tiers" in {
    derivedCap(500) shouldBe Cap(maxOffset = 400, pageLimit = 100) // Mississippi
    derivedCap(200) shouldBe Cap(maxOffset = 100, pageLimit = 100) // MWDL
  }

  it should "shrink the page when the tenant serves less than one" in {
    derivedCap(10) shouldBe Cap(maxOffset = 0, pageLimit = 10)
  }

  "servedDepth" should "find the cap wherever it is, with no tenant's number built in" in {
    Seq(200, 300, 500, 2000, 2999, 5000, 1).foreach { depth =>
      servedDepth(offset => offset < depth) shouldBe Some(depth)
    }
  }

  it should "report the most it looked for when nothing is refused" in {
    servedDepth(_ => true) shouldBe Some(MaxDepthProbed)
  }

  it should "report nothing when not even the first record is served" in {
    servedDepth(_ => false) shouldBe None
  }

  it should "cost a handful of requests, not one per offset" in {
    var asked = 0
    servedDepth { offset => asked += 1; offset < 500 }
    asked should be <= 16
  }

  // -- window choice ----------------------------------------------------------

  private val allWindows = Seq("07 days back", "30 days back", "90 days back")
  private val today = LocalDate.of(2026, 11, 30)

  "chooseWindow" should "ask for a week when discovery ran a week ago" in {
    // A weekly schedule should page a week of additions, not a quarter.
    chooseWindow(allWindows, Some(today.minusDays(5)), today) shouldBe Some("07 days back")
  }

  it should "leave a margin for the tenant's day boundaries" in {
    chooseWindow(allWindows, Some(today.minusDays(7)), today) shouldBe Some("30 days back")
  }

  it should "widen as the gap grows" in {
    chooseWindow(allWindows, Some(today.minusDays(20)), today) shouldBe Some("30 days back")
    chooseWindow(allWindows, Some(today.minusDays(60)), today) shouldBe Some("90 days back")
  }

  it should "fall back to the widest window when none reaches the last run" in {
    chooseWindow(allWindows, Some(today.minusDays(200)), today) shouldBe Some("90 days back")
  }

  it should "ask for the widest window when no complete run is on record" in {
    chooseWindow(allWindows, None, today) shouldBe Some("90 days back")
  }

  it should "not narrow on a date from the future" in {
    chooseWindow(allWindows, Some(today.plusDays(3)), today) shouldBe Some("90 days back")
  }

  // -- slicing ----------------------------------------------------------------

  private val alphabet = splitChars(DefaultAlphabet)
  private def probed(total: Int, facets: FacetCount*) = Probe(total, Seq.empty, 0, facets)
  private def methods(p: Probe, slice: Slice = Slice(), ceiling: Int = 500) =
    slicingMethods(slice, p, ceiling, DefaultFacet, alphabet)

  "slicingMethods" should "prefer a facet whose every slice already fits" in {
    val rtype = FacetCount("rtype", Seq("images" -> 400, "maps" -> 300, "text" -> 300))
    methods(probed(1000, rtype)).head shouldBe ByFacet(rtype)
  }

  it should "try the title prefix before a facet that leaves an oversized slice" in {
    val rtype = FacetCount("rtype", Seq("images" -> 900, "maps" -> 100))
    methods(probed(1000, rtype)) shouldBe Seq(ByTitlePrefix, ByFacet(rtype))
  }

  it should "never slice by a facet that does not account for every row" in {
    // A truncated top-20 list, or records with no value for the field.
    val creator = FacetCount("creator", Seq("a" -> 100, "b" -> 50))
    methods(probed(1000, creator)) shouldBe Seq(ByTitlePrefix)
  }

  it should "never slice by a facet with one value holding everything" in {
    val domain = FacetCount("domain", Seq("GRI Digital Collections" -> 1000, "other" -> 0))
    methods(probed(1000, domain)) shouldBe Seq(ByTitlePrefix)
  }

  it should "not slice by the window facet itself" in {
    val newrecords = FacetCount("newrecords", Seq("30 days back" -> 400, "90 days back" -> 1000))
    methods(probed(1000, newrecords)) shouldBe Seq(ByTitlePrefix)
  }

  it should "not reuse a facet the slice is already filtered on" in {
    val rtype = FacetCount("rtype", Seq("images" -> 400, "maps" -> 300, "text" -> 300))
    methods(probed(1000, rtype), Slice(facets = Seq("facet_rtype,include,images"))) shouldBe Seq(ByTitlePrefix)
    val dates = FacetCount("creationdate", Seq("1900" -> 600, "1901" -> 400))
    methods(probed(1000, dates), Slice(facets = Seq("facet_searchcreationdate,include,[1900 TO 1900]"))) shouldBe
      Seq(ByTitlePrefix)
  }

  it should "skip a facet with too many values to be worth a request each" in {
    val many = FacetCount("topic", (1 to MaxFacetSlices + 1).map(i => s"t$i" -> 20))
    methods(probed(1000, many)) shouldBe Seq(ByTitlePrefix)
  }

  it should "try a facet that adds up exactly before one that overlaps" in {
    // Exact is a partition on the counts alone. More than the total means the
    // values overlap, and that has to be read back before it can be believed.
    val exact = FacetCount("rtype", Seq("a" -> 450, "b" -> 550))
    val overlapping = FacetCount("topic", Seq("x" -> 300, "y" -> 300, "z" -> 300, "w" -> 300))
    methods(probed(1000, overlapping, exact), ceiling = 600).take(2) shouldBe
      Seq(ByFacet(exact), ByFacet(overlapping))
  }

  it should "offer the better-dividing facet first" in {
    val coarse = FacetCount("rtype", Seq("a" -> 450, "b" -> 550))
    val fine = FacetCount("lang", Seq("x" -> 250, "y" -> 250, "z" -> 250, "w" -> 250))
    methods(probed(1000, coarse, fine), ceiling = 600).take(2) shouldBe Seq(ByFacet(fine), ByFacet(coarse))
  }

  "ByFacet" should "add one clause per value, keeping the slice's own" in {
    val slice = Slice(prefix = "a", facets = Seq("facet_tlevel,include,online_resources"))
    val children = ByFacet(FacetCount("rtype", Seq("images" -> 1, "maps" -> 1))).children(slice, alphabet)
    children shouldBe Seq(
      Slice("a", Seq("facet_tlevel,include,online_resources", "facet_rtype,include,images")),
      Slice("a", Seq("facet_tlevel,include,online_resources", "facet_rtype,include,maps"))
    )
  }

  "ByTitlePrefix" should "extend the prefix by each character and keep the facets" in {
    val children = ByTitlePrefix.children(Slice("le", Seq("facet_rtype,include,images")), Seq("a", "b"))
    children shouldBe Seq(
      Slice("lea", Seq("facet_rtype,include,images")),
      Slice("leb", Seq("facet_rtype,include,images"))
    )
  }

  "facetClause" should "filter creation date as a range" in {
    // The tenant reports it per year but only filters on it as a range:
    // facet_creationdate,include,1976 returns nothing.
    facetClause("creationdate", "1976") shouldBe "facet_searchcreationdate,include,[1976 TO 1976]"
    facetClause("rtype", "images") shouldBe "facet_rtype,include,images"
  }

  "facetCountsOf" should "read the tenant's breakdown of a result" in {
    val json = parse(
      """{"info":{"total":3},"docs":[{"pnx":{"facets":{"rtype":["images"]}}}],
        |"facets":[{"name":"rtype","values":[{"value":"images","count":2},{"value":"maps","count":1}]},
        |          {"name":"tlevel","values":[{"value":"online_resources","count":3}]}]}""".stripMargin
    )
    facetCountsOf(json) shouldBe Seq(
      FacetCount("rtype", Seq("images" -> 2, "maps" -> 1)),
      FacetCount("tlevel", Seq("online_resources" -> 3))
    )
  }

  it should "not mistake a record's own facets section for the result's" in {
    val json = parse("""{"docs":[{"pnx":{"facets":{"rtype":["images"]}}}]}""")
    facetCountsOf(json) shouldBe Seq.empty
  }

  "Slice.label" should "say what the slice is" in {
    Slice().label shouldBe "(whole window)"
    Slice("le", Seq("facet_rtype,include,images")).label shouldBe "[title^'le' & facet_rtype,include,images]"
  }

  "messageOf" should "never repeat an API key" in {
    // HttpUtils.execute quotes the request URL in its error, key and all.
    val e = new RuntimeException("Unsuccessful request: https://x/primo/v1/search?q=a&apikey=l8xxSECRET&limit=1\nCode: 401")
    messageOf(e) should not include "l8xxSECRET"
    messageOf(e) should include("apikey=REDACTED&limit=1")
    messageOf(e) should include("Code: 401")
  }

  it should "fall back to the throwable itself when it has no message" in {
    messageOf(new IllegalStateException()) should include("IllegalStateException")
  }

  // -- last complete run ------------------------------------------------------

  "parseLastRun" should "read back the timestamp a run writes" in {
    val now = java.time.LocalDateTime.of(2026, 11, 30, 9, 0, 5)
    parseLastRun(now.format(FileTimestamp)) shouldBe Some(now)
  }

  it should "tolerate surrounding whitespace" in {
    parseLastRun(" 20261130_090005\n") shouldBe Some(java.time.LocalDateTime.of(2026, 11, 30, 9, 0, 5))
  }

  it should "return None for anything else" in {
    parseLastRun("") shouldBe None
    parseLastRun(null) shouldBe None
    parseLastRun("2026-11-30") shouldBe None
  }

  "the last-run marker" should "never be mistaken for an id file" in {
    // loadKnownIds reads every *.ids file as ids; the marker must not be one.
    LastRunFileName should not endWith IdFileSuffix
  }

  // -- proof that slices cover what they slice --------------------------------

  "partitions" should "accept slices that add up and share no record" in {
    partitions(6, 6, Seq(Set("A", "B", "C"), Set("D", "E", "F"))) shouldBe true
  }

  it should "not take an exact sum as proof when slices overlap" in {
    // [A,B,C] + [C,D,E] add up to six while F is in neither.
    partitions(6, 6, Seq(Set("A", "B", "C"), Set("C", "D", "E"))) shouldBe false
  }

  it should "not accept slices that add up to more or less than the parent" in {
    partitions(6, 7, Seq(Set("A", "B", "C"), Set("D", "E", "F", "G"))) shouldBe false
    partitions(6, 5, Seq(Set("A", "B", "C"), Set("D", "E"))) shouldBe false
  }

  it should "allow one record on several rows of the same slice" in {
    // Rows, not ids, are what add up: a slice of three rows may hold two records.
    partitions(6, 6, Seq(Set("A", "B"), Set("D", "E", "F"))) shouldBe true
  }

  // The two bodies MWDL returned on 11 December 2026, less the fields nothing reads.
  private val abandoned = parse(
    """{"info":{"totalResultsLocal":-1,"totalResultsPC":-1,"total":0,"first":1,"last":0},"docs":[],"facets":[]}"""
  )
  private val nothingFound = parse(
    """{"info":{"totalResultsLocal":0,"totalResultsPC":-1,"total":0,"first":1,"last":0},"docs":[],"facets":[]}"""
  )

  "searchGaveUp" should "tell a search the tenant abandoned from one that found nothing" in {
    searchGaveUp(abandoned) shouldBe true
    searchGaveUp(nothingFound) shouldBe false
    // An ordinary answer, and Primo Classic's, which has no local count.
    searchGaveUp(parse("""{"info":{"totalResultsLocal":712152,"totalResultsPC":-1,"total":712152},"docs":[{}]}""")) shouldBe false
    searchGaveUp(parse("""{"info":{"total":0,"last":"0","maxTotal":0,"first":"1"},"docs":[]}""")) shouldBe false
  }

  it should "keep an abandoned search from being read as a count of none, or as no records" in {
    totalOf(abandoned) shouldBe None
    answeredDocs(abandoned) shouldBe None
    totalOf(nothingFound) shouldBe Some(0)
    answeredDocs(nothingFound) shouldBe Some(Nil)
  }

  "baseTotalOf" should "count an abandoned search of the hub's whole set as none, which stops the run" in {
    baseTotalOf(abandoned) shouldBe Some(0)
    baseTotalOf(nothingFound) shouldBe Some(0)
    baseTotalOf(parse("""{"info":{"total":140060}}""")) shouldBe Some(140060)
    baseTotalOf(parse("""{"docs":[]}""")) shouldBe None
  }

  "answeredDocs" should "return the records a response lists" in {
    answeredDocs(parse("""{"info":{"total":1},"docs":[{"a":1}]}""")).map(_.size) shouldBe Some(1)
  }

  it should "read an empty list, or a count of zero, as nothing matching" in {
    answeredDocs(parse("""{"info":{"total":0},"docs":[]}""")) shouldBe Some(Nil)
    answeredDocs(parse("""{"docs":[]}""")) shouldBe Some(Nil)
    answeredDocs(parse("""{"info":{"total":0}}""")) shouldBe Some(Nil)
  }

  it should "not read a 200 with no answer in it as nothing matching" in {
    // A gateway's error page or a cut-off body: retry, do not retire the id.
    answeredDocs(parse("""{"status":"ok"}""")) shouldBe None
    answeredDocs(parse("""{"info":{"total":3}}""")) shouldBe None
    answeredDocs(parse("""{"docs":"nope"}""")) shouldBe None
  }

  "unidentifiedIn" should "count rows with no usable record id" in {
    val docs = Seq(
      parse("""{"pnx":{"control":{"recordid":["A"]}}}"""),
      parse("""{"pnx":{"control":{}}}"""),
      parse("""{"pnx":{"control":{"recordid":[""]}}}"""),
      parse("""{"pnx":{"control":{"recordid":["A"]}}}""")
    )
    unidentifiedIn(docs) shouldBe 2
    unidentifiedIn(Seq.empty) shouldBe 0
  }

  // -- results ----------------------------------------------------------------

  private def result(shortfalls: Seq[String]) = DiscoveryResult(
    shortName = "mississippi",
    window = "90 days back",
    windowTotal = 2438,
    retrieved = 2438,
    fresh = 12,
    corpusTotal = Some(117321),
    shortfalls = shortfalls
  )

  "DiscoveryResult" should "be complete only when nothing fell short" in {
    result(Seq.empty).complete shouldBe true
    result(Seq("prefix 'z' returned 4 of 9")).complete shouldBe false
  }

  it should "summarise counts on a clean run" in {
    val s = result(Seq.empty).summary
    s should include("2438 id(s)")
    s should include("12 previously unknown")
    s should include("view holds 117321")
    s should not include "INCOMPLETE"
  }

  it should "say so loudly when incomplete" in {
    val s = result(Seq("prefix 'z' returned 4 of 9")).summary
    s should include("INCOMPLETE")
    s should include("prefix 'z' returned 4 of 9")
  }

}
