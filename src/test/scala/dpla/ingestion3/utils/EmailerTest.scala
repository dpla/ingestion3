package dpla.ingestion3.utils

import org.scalatest.flatspec.AnyFlatSpec

import java.nio.file.{Files, Path}

class EmailerTest extends AnyFlatSpec {

  private def dirWithManifest(lines: String*): Path = {
    val dir = Files.createTempDirectory("emailer-test")
    Files.write(dir.resolve("_MANIFEST"), lines.mkString("\n").getBytes("UTF-8"))
    dir
  }

  "harvestTallySection" should "report the tally of the harvest the mapping read" in {
    val harvest = dirWithManifest(
      "Activity: Harvest",
      "Record count: 1051518",
      "Published total: 972059",
      "Harvested of published: 971958",
      "Tally gap: 101",
      "Tally gap percent: 0.010",
      "Merged records: 79560"
    )
    val mapping = dirWithManifest("Activity: Mapping", s"Input: $harvest/")
    val section = Emailer.harvestTallySection(mapping.toString).get
    assert(section.contains("101 (0.010%)"))
  }

  it should "be absent when the harvest took no tally" in {
    val harvest = dirWithManifest("Activity: Harvest", "Record count: 5")
    val mapping = dirWithManifest("Activity: Mapping", s"Input: $harvest")
    assert(Emailer.harvestTallySection(mapping.toString).isEmpty)
  }

  it should "be absent when a manifest is missing" in {
    val mapping = dirWithManifest("Activity: Mapping", "Input: /no/such/harvest")
    assert(Emailer.harvestTallySection(mapping.toString).isEmpty)
    assert(Emailer.harvestTallySection("/no/such/mapping").isEmpty)
  }
}
