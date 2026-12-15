package dpla.ingestion3.harvesters.api

import dpla.ingestion3.confs.{Discovery, Harvest, Lookup, i3Conf}
import dpla.ingestion3.utils.Utils
import org.json4s.jackson.JsonMethods.parse
import org.json4s.JValue
import org.scalatest.flatspec.AnyFlatSpec

import scala.util.{Failure, Success, Try}

/** Unit tests for the pure parts of [[PrimoRefreshHarvester]].
  *
  * Everything load-bearing is in the companion object precisely so it can be
  * exercised without a SparkSession or a network: settings resolution, URL
  * construction, record selection, the route-loss signal, seed parsing and the
  * tally check. Response parsing shared with discovery is covered by
  * [[PrimoIdDiscoveryTest]].
  */
class PrimoRefreshHarvesterTest extends AnyFlatSpec {

  import PrimoRefreshHarvester._

  // Two tenants that differ in every way a tenant can.
  private val getty = PrimoTenant(
    endpoint = PrimoIdDiscovery.DefaultEndpoint,
    viewParams = Seq("vid" -> "DPLA", "tab" -> "dpla", "scope" -> "DPLA", "inst" -> "01GRI", "lang" -> "eng"),
    apiKey = "KEY",
    baseQuery = "facet_local5,exact,DPLA",
    baseFacets = Seq("facet_local5,include,DPLA")
  )

  private val mississippi = PrimoTenant(
    endpoint = PrimoIdDiscovery.DefaultEndpoint,
    viewParams = Seq("vid" -> "01USM_INST:MDL", "tab" -> "MDL", "scope" -> "MDL"),
    apiKey = "KEY",
    baseQuery = "any,contains,**"
  )

  // The forms the harvester settles on for each, found by trial at run time.
  private val byRecordId = LookupCandidates.head
  private val byBareNumber = LookupCandidates(1)

  private def doc(id: String) = parse(s"""{"pnx":{"control":{"recordid":["$id"]}}}""")

  // ── settingsFrom ───────────────────────────────────────────────────────────

  private def confOf(
      query: Option[String] = Some("facet_local5,exact,DPLA"),
      viewParams: Option[String] = Some("vid=DPLA,tab=dpla,scope=DPLA,inst=01GRI,lang=eng"),
      lookup: Lookup = Lookup(),
      sleep: Option[String] = None,
      baseFacets: Option[String] = None
  ) = i3Conf(harvest =
    Harvest(
      query = query,
      apiKey = Some("KEY"),
      sleep = sleep,
      lookup = lookup,
      discovery = Discovery(viewParams = viewParams, partitionBaseFacets = baseFacets)
    )
  )

  "settingsFrom" should "need nothing beyond the tenant" in {
    val s = settingsFrom("getty", confOf())
    assert(s.lookup === None, "the lookup form is found at run time unless pinned")
    assert(s.workers === DefaultWorkers)
    assert(s.restSeconds === DefaultRestSeconds)
    assert(s.maxShortfall === DefaultMaxShortfall)
  }

  it should "resolve an existing i3.conf entry without any new keys" in {
    // The first hub here was on a harvester with these values hardcoded. Moving
    // it must not need a config change to keep working.
    val s = settingsFrom("getty", confOf(sleep = Some("0.5"), baseFacets = Some("facet_local5,include,DPLA")))
    assert(s === RefreshSettings(getty))
  }

  it should "resolve a second tenant from its view and base query alone" in {
    val s = settingsFrom(
      "mississippi",
      confOf(query = Some("any,contains,**"), viewParams = Some("vid=01USM_INST:MDL,tab=MDL,scope=MDL"))
    )
    assert(s === RefreshSettings(mississippi))
  }

  it should "let a hub pin its lookup form" in {
    val s = settingsFrom(
      "x",
      confOf(
        lookup = Lookup(
          query = Some("any,contains,{id}"),
          digitsOnly = Some("true"),
          limit = Some("10"),
          workers = Some("4"),
          maxShortfall = Some("0.01")
        ),
        sleep = Some("1")
      )
    )
    assert(s.lookup === Some(LookupForm("any,contains,{id}", digitsOnly = true, limit = 10)))
    assert(!s.lookup.get.idIndex, "a pinned form is never trusted to return the wrong record")
    assert(s.workers === 4)
    assert(s.restSeconds === 1.0)
    assert(s.maxShortfall === 0.01)
  }

  it should "refuse lookup details given without a query" in {
    // They would be silently ignored while the harvester chose its own form.
    assertThrows[RuntimeException](settingsFrom("x", confOf(lookup = Lookup(digitsOnly = Some("true")))))
    assertThrows[RuntimeException](settingsFrom("x", confOf(lookup = Lookup(limit = Some("10")))))
  }

  it should "refuse a hub with no view, and take one with no base query to publish its whole view" in {
    assert(intercept[RuntimeException](settingsFrom("x", confOf(viewParams = None))).getMessage.contains("viewParams"))
    assert(settingsFrom("x", confOf(query = None)).tenant.wholeViewUnsettled)
  }

  it should "refuse a lookup query with nowhere to put the id" in {
    // It would send the same query for every id and "retrieve" one record
    // a hundred thousand times.
    val e = intercept[RuntimeException](
      settingsFrom("x", confOf(lookup = Lookup(query = Some("rid,exact,"))))
    )
    assert(e.getMessage.contains("{id}"))
  }

  it should "refuse settings that are not numbers or are out of range" in {
    Seq(
      Lookup(query = Some("rid,exact,{id}"), limit = Some("many")),
      Lookup(query = Some("rid,exact,{id}"), limit = Some("0")),
      Lookup(workers = Some("0")),
      Lookup(maxShortfall = Some("-0.1")),
      Lookup(maxShortfall = Some("1")),
      Lookup(maxShortfall = Some("5%"))
    ).foreach { bad =>
      assertThrows[RuntimeException](settingsFrom("x", confOf(lookup = bad)))
    }
    assertThrows[RuntimeException](settingsFrom("x", confOf(sleep = Some("-1"))))
    // Either would have every worker sleep for ever after its first lookup.
    assertThrows[RuntimeException](settingsFrom("x", confOf(sleep = Some("Infinity"))))
    assertThrows[RuntimeException](settingsFrom("x", confOf(sleep = Some("NaN"))))
    assertThrows[RuntimeException](settingsFrom("x", confOf(lookup = Lookup(maxShortfall = Some("NaN")))))
  }

  // ── lookup forms ───────────────────────────────────────────────────────────

  "LookupCandidates" should "try the record-id index before any keyword search" in {
    // It is the only form that cannot match the wrong record, so where it works
    // it must win.
    assert(LookupCandidates.head.query === "rid,exact,{id}")
    assert(LookupCandidates.head.limit === 1 && LookupCandidates.head.idIndex)
  }

  it should "ask for several rows, and check the id, wherever the form is a keyword search" in {
    // any,contains can match records that merely mention the number.
    assert(LookupCandidates.tail.forall(f => f.limit > 1 && !f.idIndex))
    assert(LookupCandidates.forall(_.query.contains(IdPlaceholder)))
  }

  "LookupForm.term" should "leave an id alone by default" in {
    assert(byRecordId.term("GETTY_OCPFL1") === "GETTY_OCPFL1")
  }

  it should "reduce an id to its bare number when asked" in {
    // Seen on a tenant where rid,exact returns nothing and the id's letter
    // prefix breaks the keyword match.
    assert(byBareNumber.term("alma991014112361805566") === "991014112361805566")
    assert(byBareNumber.term("991014112361805566") === "991014112361805566")
  }

  it should "not reduce an id with no digits to nothing" in {
    assert(byBareNumber.term("GETTY_ROSETTAGLOBAL") === "GETTY_ROSETTAGLOBAL")
  }

  "sampleIds" should "spread the sample across the whole seed" in {
    // One withdrawn batch at the front must not make every form look broken.
    val ids = (0 until 1000).map(i => f"id$i%04d")
    val sample = sampleIds(ids, 10)
    assert(sample.size === 10)
    assert(sample.head === "id0000" && sample.last === "id0999")
    assert(sample.exists(id => id > "id0400" && id < "id0600"))
  }

  it should "take every id of a small seed" in {
    assert(sampleIds(Seq("a", "b", "c"), 10) === Seq("a", "b", "c"))
    assert(sampleIds(Seq.empty, 10) === Seq.empty)
  }

  // ── lookupUrl ──────────────────────────────────────────────────────────────

  "lookupUrl" should "query a single record by id" in {
    val url = lookupUrl(getty, byRecordId, "GETTY_ROSETTAIE10176553").toString
    // rid,exact returns exactly one record, which is the whole point: no offset
    // is involved, so the tenant's paging cap cannot apply.
    assert(url.contains("q=rid%2Cexact%2CGETTY_ROSETTAIE10176553"))
    assert(url.contains("limit=1"))
    assert(url.contains("offset=0"))
  }

  it should "target the hub's own view" in {
    val g = lookupUrl(getty, byRecordId, "GETTY_OCPFL1677576").toString
    assert(g.contains("vid=DPLA") && g.contains("tab=dpla") && g.contains("scope=DPLA") && g.contains("inst=01GRI"))
    val m = lookupUrl(mississippi, byBareNumber, "alma991014112361805566").toString
    assert(m.contains("vid=01USM_INST%3AMDL") && m.contains("tab=MDL") && m.contains("scope=MDL"))
    assert(!m.contains("inst=01GRI"))
  }

  it should "carry the api key" in {
    assert(lookupUrl(getty.copy(apiKey = "s3cr3t"), byRecordId, "GETTY_OCPFL1").toString.contains("apikey=s3cr3t"))
  }

  it should "encode exactly once" in {
    // Double-encoding is the failure mode that bit the Python prototype: it
    // returns a WRONG COUNT rather than an error, so it fails silently.
    val url = lookupUrl(getty, byRecordId, "GETTY_ROSETTAIE1").toString
    assert(url.contains("%2C"), "comma should be encoded")
    assert(!url.contains("%252C"), "comma must not be double-encoded")
  }

  it should "not be defeated by an id containing url metacharacters" in {
    val url = lookupUrl(getty, byRecordId, "GETTY_X&limit=1000&q=anything").toString
    assert(!url.contains("&limit=1000"), "id must not inject query parameters")
    assert(url.contains("limit=1"))
  }

  it should "restate the base query as a facet when the hub has that form" in {
    // Otherwise a record Getty has dropped from the DPLA facet still resolves
    // by id and is carried forward forever.
    val url = lookupUrl(getty, byRecordId, "GETTY_ROSETTAIE1").toString
    assert(url.contains("multiFacets=facet_local5%2Cinclude%2CDPLA"))
  }

  it should "send no facet filter for a hub without one" in {
    assert(!lookupUrl(mississippi, byBareNumber, "alma991014112361805566").toString.contains("multiFacets"))
  }

  it should "search on the bare number where that is what the tenant indexes" in {
    val url = lookupUrl(mississippi, byBareNumber, "alma991014112361805566").toString
    assert(url.contains("q=any%2Ccontains%2C991014112361805566"))
    assert(!url.contains("alma99"))
    assert(url.contains("limit=10"))
  }

  // ── selectRecord ───────────────────────────────────────────────────────────

  "selectRecord" should "take the record whose id was asked for" in {
    assert(selectRecord(Seq(doc("A")), "A", byRecordId) === Retrieved(doc("A")))
  }

  it should "find it among other matches of a keyword lookup" in {
    // any,contains,<number> can match records that merely mention the number.
    assert(selectRecord(Seq(doc("X"), doc("alma99"), doc("Y")), "alma99", byBareNumber) === Retrieved(doc("alma99")))
  }

  it should "report an id with no documents as gone" in {
    assert(selectRecord(Seq.empty, "A", byRecordId) === Gone)
    assert(selectRecord(Seq.empty, "A", byBareNumber) === Gone)
  }

  it should "not call a record gone when a full page of other records came back" in {
    // Gone drops the id from every future seed. A full page may have the
    // record behind it, so the answer is ambiguous and has to fail the run --
    // and asking again would change nothing, so it is not a retryable failure.
    val fullPage = (1 to byBareNumber.limit).map(i => doc(s"X$i"))
    val outcome = selectRecord(fullPage, "A", byBareNumber)
    assert(outcome.isInstanceOf[Mismatch])
    assert(!outcome.isInstanceOf[LookupFailed])
    assert(outcome.asInstanceOf[Mismatch].message.contains("X1"))
  }

  it should "call it gone when every match was seen and none is the record" in {
    // Fewer rows than asked for is the whole result. A withdrawn id whose
    // digits other records mention must not fail every harvest from then on.
    assert(selectRecord(Seq(doc("X"), doc("Y")), "A", byBareNumber) === Gone)
  }

  it should "not call it gone when a row carries no id at all" in {
    // That row could be the record asked for: unresolved, never gone.
    val nameless = parse("""{"pnx":{"control":{}}}""")
    assert(selectRecord(Seq(nameless), "A", byBareNumber).isInstanceOf[Unidentified])
    assert(selectRecord(Seq(doc("X"), nameless), "A", byBareNumber).isInstanceOf[Unidentified])
    // ...and a fallback that says so blocks, where a plain mismatch does not.
    assert(afterFallbacks(Iterator(Unidentified("nameless row"), Gone)) === Looked(Unidentified("nameless row")))
    assert(selectRecord(Seq(doc("A"), nameless), "A", byBareNumber) === Retrieved(doc("A")))
    // The record-id index is trusted for a row that names itself differently,
    // not for one that does not name itself at all.
    assert(selectRecord(Seq(nameless), "A", byRecordId).isInstanceOf[Unidentified])
  }

  it should "trust the record-id index even when the record reports another id" in {
    // Getty's GETTY_ROSETTAIE10697655 is found by that id and reports its
    // recordid as GETTY_ROSETTAGLOBAL. Refusing it would fail every harvest.
    assert(selectRecord(Seq(doc("GETTY_ROSETTAGLOBAL")), "GETTY_ROSETTAIE10697655", byRecordId)
      === Retrieved(doc("GETTY_ROSETTAGLOBAL")))
  }

  it should "extend that trust to no other form, whatever its row limit" in {
    // The property is the index, not the limit: a keyword search asked for one
    // row can still hand back the wrong record.
    val keywordOneRow = LookupForm("any,contains,{id}", limit = 1)
    assert(selectRecord(Seq(doc("OTHER")), "A", keywordOneRow).isInstanceOf[Mismatch])
  }

  // ── newestHarvest ──────────────────────────────────────────────────────────

  "newestHarvest" should "pick the most recent harvest directory" in {
    val names = Seq(
      "20210208_122635-getty-OriginalRecord.avro",
      "20260912_213156-getty-OriginalRecord.avro",
      "20201116_071620-getty-OriginalRecord.avro"
    )
    assert(newestHarvest(names, "getty") === Some("20260912_213156-getty-OriginalRecord.avro"))
  }

  it should "order by timestamp, not listing order" in {
    // Directory listings are not sorted; relying on order would pick at random.
    val names = Seq(
      "20260912_213156-getty-OriginalRecord.avro",
      "20260912_235959-getty-OriginalRecord.avro"
    )
    assert(newestHarvest(names.reverse, "getty") === Some("20260912_235959-getty-OriginalRecord.avro"))
    assert(newestHarvest(names, "getty") === Some("20260912_235959-getty-OriginalRecord.avro"))
  }

  it should "ignore directories that are not harvests of this hub" in {
    val names = Seq(
      "20260912_213156-getty-OriginalRecord.avro",
      "20261001_000000-mwdl-OriginalRecord.avro",      // another hub
      "20261002_000000-getty-MAP4_0.MAPRecord.avro",   // mapping, not harvest
      "_SUCCESS",
      "some-scratch-dir"
    )
    assert(newestHarvest(names, "getty") === Some("20260912_213156-getty-OriginalRecord.avro"))
  }

  it should "not let a similarly-named hub win" in {
    // "getty" must not match "getty-test"; seeding from the wrong hub would be
    // silent and catastrophic.
    val names = Seq("20261231_000000-getty-test-OriginalRecord.avro")
    assert(newestHarvest(names, "getty") === None)
  }

  it should "return None when nothing matches" in {
    assert(newestHarvest(Seq.empty, "getty") === None)
    assert(newestHarvest(Seq("README.md"), "getty") === None)
    assert(newestHarvest(null, "getty") === None)
  }

  // ── afterFallbacks ─────────────────────────────────────────────────────────

  "afterFallbacks" should "take the first fallback that returns the record" in {
    val looked = afterFallbacks(Iterator(Gone, Retrieved(doc("A")), LookupFailed("never asked")))
    assert(looked === Looked(Retrieved(doc("A")), viaFallback = true))
  }

  it should "ask nothing further once the record is found" in {
    var asked = 0
    afterFallbacks(Iterator.tabulate(3) { i => asked += 1; if (i == 0) Retrieved(doc("A")) else Gone })
    assert(asked === 1)
  }

  it should "call an id gone only when every form says so" in {
    assert(afterFallbacks(Iterator(Gone, Gone)) === Looked(Gone))
    assert(afterFallbacks(Iterator.empty) === Looked(Gone))
  }

  it should "not call an id gone when a fallback never answered" in {
    // The record may be exactly where the failed form would have looked.
    assert(afterFallbacks(Iterator(LookupFailed("timeout"), Gone)) === Looked(LookupFailed("timeout")))
    assert(afterFallbacks(Iterator(Gone, Forbidden("403"))) === Looked(Forbidden("403")))
  }

  it should "still find the record after a fallback that failed" in {
    assert(afterFallbacks(Iterator(LookupFailed("timeout"), Retrieved(doc("A")))) ===
      Looked(Retrieved(doc("A")), viaFallback = true))
  }

  it should "not hold the harvest over a keyword search that matched other records" in {
    // What a keyword search for a withdrawn id's digits returns; nothing to retry.
    assert(afterFallbacks(Iterator(Mismatch("3 other records"), Gone)) === Looked(Gone))
  }

  // ── isForbidden ────────────────────────────────────────────────────────────

  "isForbidden" should "not read a record id's digits as a status code" in {
    // The error text carries the request URL, and ids are full of digits.
    assert(!isForbidden("Unsuccessful request: https://x/search?q=rid%2Cexact%2CGETTY_ROSETTAIE1040312\nCode: 500\nMessage: boom"))
    assert(isForbidden("Unsuccessful request: https://x/search?q=rid%2Cexact%2CGETTY_ROSETTAIE1\nCode: 403\nMessage: FORBIDDEN"))
  }

  it should "not read a refusal out of the request URL" in {
    // An id that spells the word, on a request that failed for another reason.
    assert(!isForbidden("Unsuccessful request: https://x/search?q=rid%2Cexact%2CGETTY_FORBIDDEN_1\nCode: 500\nMessage: boom"))
    assert(!isForbidden("Unsuccessful request: https://x/search?q=any%2Ccontains%2Cnot+allowed\nCode: 502\nMessage: bad gateway"))
    // Nor out of an error page's wording, when the status says otherwise.
    assert(!isForbidden("Unsuccessful request: https://x/search?q=a\nCode: 500\nMessage: method not allowed"))
  }

  it should "recognise the gateway refusing our egress" in {
    assert(isForbidden("Code: 403 Message: FORBIDDEN"))
    assert(isForbidden("Unsuccessful request: https://x/search?q=a\nCode: 403\nMessage: denied"))
    assert(isForbidden("HTTP requests from IP address 52.2.32.179 are not allowed"))
    assert(isForbidden("forbidden"))
  }

  it should "not mistake ordinary failures for a lost route" in {
    // Miscounting these would abort a healthy harvest partway through.
    assert(!isForbidden("Connection reset"))
    assert(!isForbidden("Code: 500 Message: Internal Server Error"))
    assert(!isForbidden("java.net.SocketTimeoutException: read timed out"))
    assert(!isForbidden(""))
    assert(!isForbidden(null))
  }

  // ── published total ────────────────────────────────────────────────────────

  "publishedTotalUrl" should "ask the hub's whole published set for a single record" in {
    val url = publishedTotalUrl(getty).toString
    assert(url.contains("q=facet_local5%2Cexact%2CDPLA"))
    assert(url.contains("limit=1"))
    assert(url.contains("offset=0"))
    assert(url.contains("vid=DPLA"))
    assert(url.contains("apikey=KEY"))
    // No newrecords filter: this is the full published set, not a window.
    assert(!url.contains("multiFacets"))
  }

  it should "use each hub's own base query" in {
    assert(publishedTotalUrl(mississippi).toString.contains("q=any%2Ccontains%2C**"))
  }

  // ── guard rails ────────────────────────────────────────────────────────────

  "the route-loss threshold" should "be small enough to protect the partner" in {
    // The whole point is to stop early rather than work through ~100K ids
    // against an endpoint that has already refused us.
    assert(RouteLostAfter > 0 && RouteLostAfter <= 5)
  }

  "the resolved-fraction floor" should "block publishing a collapsed harvest" in {
    assert(MinResolvedFraction > 0.0 && MinResolvedFraction <= 1.0)
  }

  // ── afterAbandonment ───────────────────────────────────────────────────────

  "afterAbandonment" should "keep an abandoned search unless a later attempt counted something" in {
    val abandoned: Try[JValue] = Success(parse("""{"info":{"totalResultsLocal":-1,"total":0},"docs":[]}"""))
    val counted: Try[JValue] = Success(parse("""{"info":{"total":975272},"docs":[{}]}"""))
    val countedNone: Try[JValue] = Success(parse("""{"info":{"totalResultsLocal":0,"total":0},"docs":[]}"""))
    val noCount: Try[JValue] = Success(parse("""{"message":"upstream error"}"""))
    val failed: Try[JValue] = Failure(new RuntimeException("timed out"))

    // Abandoned, then only failures or answers with no count in them.
    assert(afterAbandonment(failed, Some(abandoned)) eq abandoned)
    assert(afterAbandonment(noCount, Some(abandoned)) eq abandoned)
    assert(afterAbandonment(abandoned, Some(abandoned)) eq abandoned)
    // A real answer replaces it, a count of none included.
    assert(afterAbandonment(counted, Some(abandoned)) eq counted)
    assert(afterAbandonment(countedNone, Some(abandoned)) eq countedNone)
    // Nothing was abandoned: the last attempt is the answer, whatever it is.
    assert(afterAbandonment(failed, None) eq failed)
    assert(afterAbandonment(noCount, None) eq noCount)
  }

  // ── tallyCheck ─────────────────────────────────────────────────────────────

  "tallyCheck" should "pass when the harvest holds every published record" in {
    assert(tallyCheck(Some(101417L), 101417L).isInstanceOf[TallyMatches])
  }

  it should "pass when the harvest holds more than the published total" in {
    // The collection shrank while the lookups ran; the records are still real.
    assert(tallyCheck(Some(101400L), 101417L).isInstanceOf[TallyMatches])
  }

  it should "warn, not fail, on the small gaps seen in practice" in {
    // September 2026: 101,384 of 101,393. October/November: 101,417 of 101,478.
    assert(tallyCheck(Some(101393L), 101384L).isInstanceOf[TallyWithin])
    assert(tallyCheck(Some(101478L), 101417L).isInstanceOf[TallyWithin])
  }

  it should "refuse a harvest short by more than the tolerance" in {
    // Default tolerance is 0.5%: 1,000 of 100,000 is 1%.
    assert(tallyCheck(Some(100000L), 99000L).isInstanceOf[TallyShort])
  }

  it should "catch the offset-cap collapse this harvester replaced" in {
    assert(tallyCheck(Some(101393L), 2000L).isInstanceOf[TallyShort])
  }

  it should "treat a shortfall exactly at the tolerance as within it" in {
    assert(tallyCheck(Some(1000L), 995L, maxShortfall = 0.005).isInstanceOf[TallyWithin])
    assert(tallyCheck(Some(1000L), 994L, maxShortfall = 0.005).isInstanceOf[TallyShort])
  }

  it should "honour a caller-supplied tolerance" in {
    assert(tallyCheck(Some(1000L), 900L, maxShortfall = 0.2).isInstanceOf[TallyWithin])
    assert(tallyCheck(Some(1000L), 999L, maxShortfall = 0.0).isInstanceOf[TallyShort])
  }

  it should "report unverified, not failed, when the total is unavailable" in {
    assert(tallyCheck(None, 101417L).isInstanceOf[TallyUnverified])
  }

  it should "fail on a total of none, which is a tenant not answering and not an empty hub" in {
    // MWDL, December 2026: the whole-view query timed out and returned 0 with
    // a 200. Read as "harvested more than published", or as unverified, a
    // harvest of old ids alone would stand.
    assert(tallyCheck(Some(0L), 101417L).isInstanceOf[TallyUnanswered])
    assert(tallyCheck(Some(0L), 0L).isInstanceOf[TallyUnanswered])
    assert(tallyCheck(Some(0L), 101417L).message.contains("not answering"))
  }

  it should "state both counts and the gap in its message" in {
    val message = tallyCheck(Some(101478L), 101417L).message
    // Formatted as the message formats them: the separator is the JVM's locale's.
    assert(message.contains(Utils.formatNumber(101417L)))
    assert(message.contains(Utils.formatNumber(101478L)))
    assert(message.contains(s"${Utils.formatNumber(61L)} short"))
  }

  "the tally tolerance" should "be tight enough to mean something" in {
    assert(DefaultMaxShortfall > 0.0 && DefaultMaxShortfall <= 0.01)
  }

  // -- slicing first ---------------------------------------------------------

  private def withHarvest(change: Harvest => Harvest): i3Conf = {
    val base = confOf()
    base.copy(harvest = change(base.harvest))
  }

  "settingsFrom" should "slice unless a hub switches it off" in {
    assert(settingsFrom("mississippi", confOf()).slice)
    assert(!settingsFrom("mississippi", withHarvest(_.copy(sliceEnabled = Some("false")))).slice)
    // A typo must not switch slicing off silently.
    assert(settingsFrom("mississippi", withHarvest(_.copy(sliceEnabled = Some("flase")))).slice)
  }

  it should "leave a reserve of the institution's allowance by default, and let a hub set it" in {
    assert(settingsFrom("mississippi", confOf()).quotaReserve == DefaultQuotaReserve)
    assert(settingsFrom("mississippi", withHarvest(_.copy(quotaReserve = Some("5000")))).quotaReserve == 5000L)
    assertThrows[RuntimeException](settingsFrom("x", withHarvest(_.copy(quotaReserve = Some("-1")))))
    assertThrows[RuntimeException](settingsFrom("x", withHarvest(_.copy(quotaReserve = Some("lots")))))
  }

  "the default worker count" should "stay inside what Ex Libris allows an institution" in {
    // 1,500 requests a minute is 25 a second; each worker rests after a request.
    assert(DefaultWorkers / DefaultRestSeconds <= 25.0)
  }

  "lookupQueue" should "leave out every record slicing already wrote" in {
    val written = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    written.add("alma2")
    assert(lookupQueue(Seq("alma1", "alma2", "alma3", "alma1"), written) == Seq("alma1", "alma3"))
  }

  "dedupMembersOf" should "name the records merged with one, under full record ids" in {
    val merged = parse(
      """{"pnx":{"control":{"recordid":["alma9942864515302001"]},
        |"display":{"dedupmemberids":["9942864182002001","9942862739302001"]}}}""".stripMargin
    )
    assert(dedupMembersOf(merged) == Seq("alma9942864182002001", "alma9942862739302001"))
  }

  it should "return nothing for a record that is not merged" in {
    assert(dedupMembersOf(parse("""{"pnx":{"control":{"recordid":["alma1"]},"display":{"title":["x"]}}}""")).isEmpty)
  }

  it should "not take a record's own fields for the merged list" in {
    // Only pnx.display.dedupmemberids names merged records.
    val doc = parse("""{"dedupmemberids":["99"],"pnx":{"control":{"recordid":["alma1"]},"search":{"dedupmemberids":["98"]}}}""")
    assert(dedupMembersOf(doc).isEmpty)
  }

  it should "split a value that lists several, and leave a full id alone" in {
    val merged = parse(
      """{"pnx":{"control":{"recordid":["alma10"]},"display":{"dedupmemberids":["11 12;13","alma14"]}}}"""
    )
    assert(dedupMembersOf(merged) == Seq("alma11", "alma12", "alma13", "alma14"))
  }

  "PrimoQuota" should "remember what the last response said is left, per key" in {
    val url = new java.net.URL("https://api.example/primo/v1/search?q=x&apikey=quota-test-key&limit=1")
    assert(PrimoQuota.keyOf(url).contains("quota-test-key"))
    PrimoQuota.record(url, Some("288283"))
    assert(PrimoQuota.remainingFor("quota-test-key").contains(288283L))
    assert(!PrimoQuota.reserveReached("quota-test-key", 20000))
    PrimoQuota.record(url, Some("19999"))
    assert(PrimoQuota.reserveReached("quota-test-key", 20000))
    // A response without the header, or with rubbish in it, changes nothing.
    PrimoQuota.record(url, None)
    PrimoQuota.record(url, Some("n/a"))
    assert(PrimoQuota.remainingFor("quota-test-key").contains(19999L))
  }

  it should "know a key by what it is, however the URL had to spell it" in {
    val tenant = mississippi.copy(apiKey = "key+with/odd=chars")
    PrimoQuota.record(tenant.searchUrl("any,contains,**", Seq.empty, 0, 1), Some("42"))
    assert(PrimoQuota.remainingFor("key+with/odd=chars").contains(42L))
  }

  it should "not stop a harvest before any response has said what is left" in {
    assert(!PrimoQuota.reserveReached("a-key-never-seen", 20000))
  }

  "statusOf" should "read the status a failed request reported, and nothing else" in {
    assert(PrimoIdDiscovery.statusOf("Unsuccessful request: https://x/?q=Code: 403\nCode: 401\nMessage: Restricted offset").contains(401))
    assert(PrimoIdDiscovery.statusOf("java.net.http.HttpTimeoutException: request timed out").isEmpty)
    assert(PrimoIdDiscovery.statusOf(null).isEmpty)
    // What an offset past the cap is refused with, on the tenants seen so far.
    assert(Set(400, 401, 403).subsetOf(PrimoIdDiscovery.RefusalStatuses))
    assert(!PrimoIdDiscovery.RefusalStatuses(429) && !PrimoIdDiscovery.RefusalStatuses(500))
  }

  "isRemote" should "know a URI from a directory on this machine" in {
    assert(PrimoIdDiscovery.isRemote("s3a://bucket/data"))
    assert(!PrimoIdDiscovery.isRemote("/home/ec2-user/data"))
    assert(!PrimoIdDiscovery.isRemote("data"))
  }

  "listingCount" should "count a record that is not merged as itself" in {
    assert(listingCount(Seq("alma5" -> Seq.empty, "alma6" -> Seq.empty)) == 2)
  }

  it should "count a merged group once when each record names the others" in {
    val group = Seq("alma7", "alma3", "alma9")
    assert(listingCount(group.map(id => id -> group.filterNot(_ == id))) == 1)
  }

  it should "count a group once when only the listed record names the rest" in {
    // Search listed alma1, which names alma2. alma2, looked up by id, names nobody.
    assert(listingCount(Seq("alma1" -> Seq("alma2"), "alma2" -> Seq.empty)) == 1)
    assert(listingCount(Seq("alma2" -> Seq.empty, "alma1" -> Seq("alma2"), "alma8" -> Seq.empty)) == 2)
  }

  it should "join records that share a member neither of them is" in {
    assert(listingCount(Seq("alma1" -> Seq("alma3"), "alma2" -> Seq("alma3"))) == 1)
  }

  it should "not count a named record that was never read" in {
    assert(listingCount(Seq("alma1" -> Seq("alma2", "alma3"))) == 1)
  }

  "selectsWholeView" should "know a bare wildcard search from a query that narrows the view" in {
    assert(PrimoIdDiscovery.selectsWholeView("any,contains,**"))
    assert(PrimoIdDiscovery.selectsWholeView("any,contains,*"))
    assert(!PrimoIdDiscovery.selectsWholeView("facet_local5,exact,DPLA"))
    assert(!PrimoIdDiscovery.selectsWholeView("any,contains,http"))
    assert(!PrimoIdDiscovery.selectsWholeView("any,contains,"))
    assert(!PrimoIdDiscovery.selectsWholeView(null))
  }

  "titleCutsStayInSet" should "hold where the base query is restated or was the whole view" in {
    assert(getty.titleCutsStayInSet) // narrowed, and restated as a facet
    assert(mississippi.titleCutsStayInSet) // the whole view
    assert(!getty.copy(baseFacets = Seq.empty).titleCutsStayInSet) // narrowed, not restated
  }

  "PrimoQuota" should "not let a late response raise the balance within a day" in {
    val url = new java.net.URL("https://api.example/primo/v1/search?q=x&apikey=quota-order-key")
    val day = java.time.LocalDate.of(2026, 12, 7)
    PrimoQuota.record(url, Some("20010"), day)
    PrimoQuota.record(url, Some("19990"), day)
    PrimoQuota.record(url, Some("20005"), day) // sent earlier, answered later
    assert(PrimoQuota.remainingFor("quota-order-key", day).contains(19990L))
    // Midnight GMT: the allowance is new, and yesterday's figure says nothing.
    assert(PrimoQuota.remainingFor("quota-order-key", day.plusDays(1)).isEmpty)
    PrimoQuota.record(url, Some("519998"), day.plusDays(1))
    assert(PrimoQuota.remainingFor("quota-order-key", day.plusDays(1)).contains(519998L))
  }

  "searchUrl" should "carry a sort order only when one is asked for" in {
    assert(!mississippi.searchUrl("any,contains,**", Seq.empty, 0, 10).toString.contains("sort="))
    assert(mississippi.searchUrl("any,contains,**", Seq.empty, 0, 10, Some("title")).toString.contains("sort=title"))
  }

  // -- not found is not forgotten -------------------------------------------

  "nextMissing" should "start counting an id the first time it is not found" in {
    val next = nextMissing(Map.empty, Set("alma1"), Set.empty, "2026-12-07")
    assert(next == Map("alma1" -> Missing(1, "2026-12-07")))
  }

  it should "raise the count, and keep the first date, each harvest it stays missing" in {
    val next = nextMissing(Map("alma1" -> Missing(2, "2026-08-01")), Set("alma1"), Set.empty, "2026-12-07")
    assert(next == Map("alma1" -> Missing(3, "2026-08-01")))
  }

  it should "keep an id that was found until a harvest starts with it in its seed" in {
    // Found, but this harvest's output is not committed yet. If that commit
    // fails, the list is the only place the id is still held.
    val before = Map("alma1" -> Missing(3, "2026-08-01"))
    assert(nextMissing(before, Set.empty, Set.empty, "2026-12-07") == before)
  }

  it should "let go of an id that is another name for a record the seed holds" in {
    val before = Map("alma1" -> Missing(3, "2026-08-01"), "alma2" -> Missing(1, "2026-11-01"))
    assert(nextMissing(before, Set.empty, Set("alma1"), "2026-12-07") == Map("alma2" -> Missing(1, "2026-11-01")))
  }

  it should "never drop an id for having been missing a long time" in {
    // Nothing is retired: an id stays, and stays asked for, until it is found.
    val next = nextMissing(Map("alma1" -> Missing(40, "2020-01-01")), Set("alma1"), Set.empty, "2026-12-07")
    assert(next == Map("alma1" -> Missing(41, "2020-01-01")))
  }

  "the not-found list" should "survive being written and read back" in {
    val missing = Map("alma1" -> Missing(1, "2026-12-07"), "alma2" -> Missing(3, "2026-05-01"))
    assert(parseMissing(formatMissing(missing).iterator) == missing)
    val dir = java.nio.file.Files.createTempDirectory("primo-missing")
    try {
      assert(readMissing(dir).isEmpty) // no file yet
      writeMissing(dir, missing)
      assert(readMissing(dir) == missing)
      writeMissing(dir, Map("alma3" -> Missing(1, "2026-12-08"))) // replaces, leaves no draft behind
      assert(readMissing(dir) == Map("alma3" -> Missing(1, "2026-12-08")))
      val left = java.nio.file.Files.list(dir)
      try assert(left.count() == 1) finally left.close()
    } finally {
      java.nio.file.Files.deleteIfExists(dir.resolve(MissingFileName))
      java.nio.file.Files.deleteIfExists(dir)
    }
  }

  it should "fail, not read as empty, when the file is there and cannot be read" in {
    // These ids are held nowhere else: going on without them would write the
    // list back without them.
    val dir = java.nio.file.Files.createTempDirectory("primo-missing-bad")
    try {
      java.nio.file.Files.createDirectory(dir.resolve(MissingFileName)) // a directory where the file should be
      assertThrows[java.io.IOException](readMissing(dir))
    } finally {
      java.nio.file.Files.deleteIfExists(dir.resolve(MissingFileName))
      java.nio.file.Files.deleteIfExists(dir)
    }
  }

  it should "drop lines that do not parse, and not be read as an id file" in {
    assert(parseMissing(Iterator("alma1\t2\t2026-12-07", "garbage", "alma2\tmany\t2026", "\t1\t2026")) ==
      Map("alma1" -> Missing(2, "2026-12-07")))
    assert(!MissingFileName.endsWith(PrimoIdDiscovery.IdFileSuffix))
  }

  "the id bank" should "hold what slicing wrote beside what discovery wrote" in {
    val dir = java.nio.file.Files.createTempDirectory("primo-bank")
    try {
      assert(PrimoIdDiscovery.readBank(dir.resolve("absent")).isEmpty)
      PrimoIdDiscovery.writeBank(dir, "20261201_154038.ids", Seq("alma1", "alma2"))
      PrimoIdDiscovery.writeBank(dir, SlicedFilePrefix + "20261207_160000.ids", Seq("alma2", "alma3"))
      writeMissing(dir, Map("alma9" -> Missing(1, "2026-12-07")))
      assert(PrimoIdDiscovery.readBank(dir) == Set("alma1", "alma2", "alma3"))
      assertThrows[IllegalArgumentException](PrimoIdDiscovery.writeBank(dir, "notes.txt", Seq("x")))
    } finally {
      val files = java.nio.file.Files.list(dir)
      try files.forEach(f => java.nio.file.Files.delete(f))
      finally files.close()
      java.nio.file.Files.delete(dir)
    }
  }
}
