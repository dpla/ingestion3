package dpla.ingestion3.utils

import org.scalatest.flatspec.AnyFlatSpec

import java.nio.file.{Files, Path}

class EmailerTest extends AnyFlatSpec {

  private def dirWithManifest(lines: String*): Path = {
    val dir = Files.createTempDirectory("emailer-test")
    Files.write(dir.resolve("_MANIFEST"), lines.mkString("\n").getBytes("UTF-8"))
    dir
  }

  "harvestTallySection" should "report the tally the mapping carried from its harvest" in {
    val mapping = dirWithManifest(
      "Activity: Mapping",
      "Record count: 1,045,177",
      "Input: /data/mwdl/harvest/pruned-since",
      "Published total: 972059",
      "Harvested of published: 971958",
      "Tally gap: 101",
      "Tally gap percent: 0.010",
      "Merged records: 79560"
    )
    val section = Emailer.harvestTallySection(mapping.toString).get
    assert(section.contains("101 (0.010%)"))
  }

  it should "be absent when the mapping carries no tally" in {
    val mapping = dirWithManifest("Activity: Mapping", "Input: /data/x/harvest/y")
    assert(Emailer.harvestTallySection(mapping.toString).isEmpty)
  }

  it should "be absent when the mapping has no manifest" in {
    assert(Emailer.harvestTallySection("/no/such/mapping").isEmpty)
  }
}
