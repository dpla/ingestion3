package dpla.ingestion3.harvesters

import org.scalatest.flatspec.AnyFlatSpec

class HarvestTallyTest extends AnyFlatSpec {

  import HarvestTally._

  "notes" should "record the gap against the published total" in {
    val n = notes(Some(972059L), 971958L, 1051518L)
    assert(n(Published) === "972059")
    assert(n(Harvested) === "971958")
    assert(n(Gap) === "101")
    assert(n(GapPercent) === "0.010")
    assert(n(Merged) === "79560")
  }

  it should "record no gap when the harvest holds more than the total" in {
    val n = notes(Some(100L), 104L, 104L)
    assert(n(Gap) === "0")
    assert(n(GapPercent) === "0.000")
    assert(n(Merged) === "0")
  }

  it should "say the gap is not verified when the total was not read" in {
    val n = notes(None, 50L, 50L)
    assert(n(Gap) === NotVerified)
    assert(!n.contains(Published))
    assert(!n.contains(GapPercent))
    assert(n(Harvested) === "50")
  }

  "parse" should "read manifest lines, keeping colons in the value" in {
    val m = parse(Seq("Activity: Harvest", "Input: s3://bucket/a/b", "no separator", "Tally gap: not verified"))
    assert(m === Map("Activity" -> "Harvest", "Input" -> "s3://bucket/a/b", "Tally gap" -> "not verified"))
  }

  "carriedFrom" should "take only the tally lines of a harvest's manifest" in {
    val dir = java.nio.file.Files.createTempDirectory("harvest-tally-test")
    val lines = notes(Some(972059L), 971958L, 1051518L) ++ Map("Activity" -> "Harvest", "Record count" -> "1051518")
    java.nio.file.Files.write(
      dir.resolve("_MANIFEST"),
      lines.map { case (k, v) => s"$k: $v" }.mkString("\n").getBytes("UTF-8")
    )
    val hadoop = new org.apache.hadoop.conf.Configuration()
    assert(carriedFrom(dir.toString, hadoop) === notes(Some(972059L), 971958L, 1051518L))
    assert(carriedFrom(s"$dir/", hadoop) === notes(Some(972059L), 971958L, 1051518L))
  }

  it should "be empty for a harvest with no tally or no manifest" in {
    val dir = java.nio.file.Files.createTempDirectory("harvest-tally-test")
    val hadoop = new org.apache.hadoop.conf.Configuration()
    assert(carriedFrom(dir.toString, hadoop).isEmpty)
    java.nio.file.Files.write(dir.resolve("_MANIFEST"), "Activity: Harvest\nRecord count: 5".getBytes("UTF-8"))
    assert(carriedFrom(dir.toString, hadoop).isEmpty)
  }

  "report" should "give the hub its figures" in {
    val text = report(notes(Some(972059L), 971958L, 1051518L)).get
    assert(text.contains("Harvest Completeness"))
    assert(text.contains("972,059"))
    assert(text.contains("971,958"))
    assert(text.contains("101 (0.010%)"))
    assert(text.contains("79,560"))
  }

  it should "leave out the merged records when there are none" in {
    val text = report(notes(Some(100L), 100L, 100L)).get
    assert(text.contains("0 (0.000%)"))
    assert(!text.contains("merges"))
  }

  it should "say so when the total was not read" in {
    val text = report(notes(None, 50L, 50L)).get
    assert(text.contains("could not be read"))
  }

  it should "be absent for a harvest that took no tally" in {
    assert(report(Map("Activity" -> "Harvest", "Record count" -> "5")).isEmpty)
  }
}
