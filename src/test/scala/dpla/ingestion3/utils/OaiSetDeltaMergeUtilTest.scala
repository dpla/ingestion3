package dpla.ingestion3.utils

import dpla.ingestion3.utils.OaiSetDeltaMergeUtil._
import org.scalatest.flatspec.AnyFlatSpec

class OaiSetDeltaMergeUtilTest extends AnyFlatSpec {

  private def doc(header: String, requestSet: Option[String] = None): String = {
    val req = requestSet.map(s => s"""<request verb="ListRecords" metadataPrefix="MODS" set="$s"/>""").getOrElse(
      """<request verb="ListRecords" metadataPrefix="MODS"/>"""
    )
    s"""<record><header><identifier>oai:x:1</identifier>$header</header><metadata><mods/></metadata><about>$req</about></record>"""
  }

  "setSpecs" should "read every setSpec in the header" in {
    val d = doc("<setSpec>utc_p16877coll2</setSpec><setSpec>p15138coll33</setSpec>")
    assert(setSpecs(d) == Seq("utc_p16877coll2", "p15138coll33"))
  }

  it should "include the set the record was harvested from" in {
    val d = doc("<setSpec>a</setSpec>", Some("b"))
    assert(setSpecs(d) == Seq("a", "b"))
  }

  it should "not repeat a set found in both places" in {
    assert(setSpecs(doc("<setSpec>a</setSpec>", Some("a"))) == Seq("a"))
  }

  it should "handle namespace prefixes, attributes and whitespace" in {
    val d = doc("""<oai:setSpec xmlns:oai="x">  a  </oai:setSpec><setSpec class="y">b</setSpec>""")
    assert(setSpecs(d) == Seq("a", "b"))
  }

  it should "unescape entities" in {
    assert(setSpecs(doc("<setSpec>a&amp;b</setSpec>")) == Seq("a&b"))
  }

  it should "return nothing for a record with no set" in {
    assert(setSpecs(doc("")) == Seq.empty)
    assert(setSpecs(doc("<setSpec>  </setSpec>")) == Seq.empty)
    assert(setSpecs(null) == Seq.empty)
  }

  it should "not mistake setSpecs element names for setSpec" in {
    assert(setSpecs(doc("<setSpecs>a</setSpecs>")) == Seq.empty)
  }

  "keepFromBase" should "drop a record whose sets were all re-harvested" in {
    assert(!keepFromBase(Seq("a"), Set("a", "b")))
    assert(!keepFromBase(Seq("a", "b"), Set("a", "b")))
  }

  it should "keep a record that is also in a set that was not re-harvested" in {
    assert(keepFromBase(Seq("a", "c"), Set("a", "b")))
    assert(keepFromBase(Seq("c"), Set("a", "b")))
  }

  it should "keep a record with no set" in {
    assert(keepFromBase(Seq.empty, Set("a")))
  }

  "parseSets" should "trim, drop blanks and dedupe" in {
    assert(parseSets(" a, b,,a ,") == Set("a", "b"))
    assert(parseSets("") == Set.empty)
  }

  "emptiedSets" should "list sets that had base records but no delta records" in {
    val base = Map("a" -> 10L, "b" -> 5L, "c" -> 3L)
    val delta = Map("a" -> 9L, "d" -> 4L)
    assert(emptiedSets(Set("a", "b", "c", "d", "e"), base, delta) == Seq("b", "c"))
  }

  "validOutputName" should "accept only a harvest activity directory name" in {
    assert(validOutputName("/data/tn/harvest/20261203_101500-tn-OriginalRecord.avro"))
    assert(validOutputName("/data/tn/harvest/20261203_101500-tn-OriginalRecord.avro/"))
    assert(!validOutputName("/data/tn/harvest/202612_000000-tn-OriginalRecord.avro"))
    assert(!validOutputName("/data/tn/harvest/merged.avro"))
  }
}
