package dpla.ingestion3.entries.ingest

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

class DiscoverIdsEntryTest extends AnyFlatSpec with Matchers {

  "isEnabled" should "accept the usual affirmatives" in {
    Seq("true", "TRUE", " yes ", "on", "1").foreach { v =>
      withClue(s"'$v': ")(DiscoverIdsEntry.isEnabled(Some(v)) shouldBe true)
    }
  }

  it should "treat absent, false and anything unrecognised as disabled" in {
    // A typo must switch a hub off rather than on: an unexpectedly disabled hub
    // is visible in the run summary, an unexpectedly enabled one hits a
    // partner's endpoint unannounced.
    Seq(None, Some("false"), Some(""), Some("ture"), Some("maybe")).foreach { v =>
      withClue(s"$v: ")(DiscoverIdsEntry.isEnabled(v) shouldBe false)
    }
  }

  "enabledHubs" should "list only hubs switched on" in {
    val conf = writeTempConf(
      """getty.provider = "Getty"
        |getty.harvest.discovery.enabled = false
        |mississippi.provider = "MDL"
        |mississippi.harvest.discovery.enabled = true
        |mwdl.provider = "MWDL"
        |ohio.provider = "Ohio"
        |ohio.harvest.type = "oai"
        |""".stripMargin
    )
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq("mississippi")
    finally Files.deleteIfExists(conf)
  }

  it should "return empty when no hub is enabled" in {
    val conf = writeTempConf("""ohio.harvest.type = "oai"""")
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq.empty
    finally Files.deleteIfExists(conf)
  }

  it should "list every enabled hub, sorted" in {
    val conf = writeTempConf(
      """zeta.harvest.discovery.enabled = true
        |alpha.harvest.discovery.enabled = true
        |""".stripMargin
    )
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq("alpha", "zeta")
    finally Files.deleteIfExists(conf)
  }

  it should "accept an unquoted HOCON boolean" in {
    val conf = writeTempConf("""a.harvest.discovery.enabled = true""")
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq("a")
    finally Files.deleteIfExists(conf)
  }

  it should "not be tripped by a hub key that is a plain string" in {
    // Top-level scalars exist in i3.conf; asking them for a nested path throws,
    // and that must not take the whole enumeration down.
    val conf = writeTempConf(
      """someGlobal = "value"
        |mississippi.harvest.discovery.enabled = true
        |""".stripMargin
    )
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq("mississippi")
    finally Files.deleteIfExists(conf)
  }

  it should "raise rather than guess when the conf file is missing" in {
    a[RuntimeException] should be thrownBy
      DiscoverIdsEntry.enabledHubs("/nonexistent/path/to/i3.conf")
  }

  it should "follow a flag set by substitution, as a named run does" in {
    val conf = writeTempConf(
      """flags.primo = true
        |getty.harvest.discovery.enabled = ${flags.primo}
        |ohio.harvest.discovery.enabled = false
        |""".stripMargin
    )
    try DiscoverIdsEntry.enabledHubs(conf.toString) shouldBe Seq("getty")
    finally Files.deleteIfExists(conf)
  }

  "selectHubs" should "report a hub whose flag is a typo, without enabling it" in {
    val conf = writeTempConf(
      """getty.harvest.discovery.enabled = true
        |mississippi.harvest.discovery.enabled = ture
        |ohio.harvest.discovery.enabled = false
        |texas.provider = "Texas"
        |""".stripMargin
    )
    try {
      val selection = DiscoverIdsEntry.selectHubs(conf.toString)
      selection.enabled shouldBe Seq("getty")
      // Only the typo: a plain off and an absent flag are not mistakes.
      selection.misconfigured.map(_._1) shouldBe Seq("mississippi")
      selection.misconfigured.head._2 should include("ture")
    } finally Files.deleteIfExists(conf)
  }

  "isRecognised" should "tell a typo from a plain on or off" in {
    Seq("true", "YES", " on ", "1", "false", "No", "off", "0", "").foreach { v =>
      withClue(s"'$v': ")(DiscoverIdsEntry.isRecognised(v) shouldBe true)
    }
    Seq("ture", "enabled", "2").foreach { v =>
      withClue(s"'$v': ")(DiscoverIdsEntry.isRecognised(v) shouldBe false)
    }
  }

  private def writeTempConf(contents: String): Path = {
    val p = Files.createTempFile("discovery-test", ".conf")
    Files.write(p, contents.getBytes(StandardCharsets.UTF_8))
    p
  }
}
