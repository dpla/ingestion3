package dpla.ingestion3.mappers.providers

import dpla.ingestion3.mappers.JsonMapper
import dpla.ingestion3.mappers.utils.{Document, MappingNotice}
import dpla.ingestion3.messages.IngestLogLevel
import dpla.ingestion3.utils.FlatFileIO
import dpla.ingestion3.model._
import org.json4s.JsonAST.JValue
import org.json4s.jackson.JsonMethods._
import org.scalatest.BeforeAndAfter
import org.scalatest.flatspec.AnyFlatSpec

class MississippiMappingTest extends AnyFlatSpec with BeforeAndAfter {

  val shortName = "mississippi"
  val jsonString: String = new FlatFileIO().readFileAsString("/ms.json")
  val json: Document[JValue] = Document(parse(jsonString))
  val extractor = new MississippiMapping

  // Records from the December 2026 harvest, as harvested.
  private def record(name: String): Document[JValue] =
    Document(parse(new FlatFileIO().readFileAsString(s"/$name.json")))

  // Civil War and Reconstruction Governors of Mississippi: no lds02.
  val cwrgm: Document[JValue] = record("ms_cwrgm")
  val cwrgmNoHousedStatement: Document[JValue] =
    record("ms_cwrgm_no_housed_statement")
  // University of Mississippi eGrove: rights URI inside a link, and a record
  // whose link did not survive into Primo.
  val egroveRightsLink: Document[JValue] = record("ms_egrove_rights_link")
  val egroveNoLink: Document[JValue] = record("ms_egrove_no_link")

  it should "use the provider short name when minting DPLA ids" in {
    assert(extractor.useProviderName === true)
  }

  it should "return the correct provider name" in {
    assert(extractor.getProviderName === Some("mississippi"))
  }

  it should "extract the correct original ID" in {
    val expected = Some(
      "https://na04.alma.exlibrisgroup.com/primaws/rest/pub/pnxs/L/991014100609305566"
    )
    assert(extractor.originalId(json) === expected)
  }

  it should "extract the correct previews" in {
    val expected = Seq(
      "http://cdm16631.contentdm.oclc.org/utils/getthumbnail/collection/p16631coll10/id/3729"
    )
      .map(stringOnlyWebResource)
    assert(extractor.preview(json) === expected)
  }

  it should "extract the correct language" in {
    val expected = Seq("eng").map(nameOnlyConcept)
    assert(extractor.language(json) === expected)
  }

  it should "extract the correct subjects" in {
    val expected = Seq("Piano").map(nameOnlyConcept)
    assert(extractor.subject(json) === expected)
  }

  it should "extract the correct title" in {
    val expected = Seq("My Ramapoo")
    assert(extractor.title(json) === expected)
  }

  it should "extract the correct formats" in {
    val expected = Seq("1 score; (6 p.)", "JPEG")
    assert(extractor.format(json) === expected)
  }

  it should "extract the correct description" in {
    val expected = Seq(
      "Illustration of Native American girl sitting and Native American man on  horse. Forest and teepees"
    )
    assert(extractor.description(json) === expected)
  }

  it should "extract the correct rights" in {
    val expected = Seq("Item Unavailable Due to Copyright Restrictions")
    assert(extractor.rights(json) === expected)
  }

  it should "extract the correct identifiers" in {
    val expected = Seq(
      "011491515-1910",
      "32278011491515",
      "Box 85",
      "Folder 1",
      "Piece 7",
      "digital_TIF_archive\\Templeton_master\\Folder_85-1",
      "http://cdm16631.contentdm.oclc.org/cdm/ref/collection/p16631coll10/id/3729",
      "oai:cdm16631.contentdm.oclc.org:p16631coll10/3729"
    )
    assert(extractor.identifier(json) === expected)
  }

  it should "extract the correct dates" in {
    val expected = Seq("1910").map(stringOnlyTimeSpan)
    assert(extractor.date(json) === expected)
  }

  it should "extract the correct creator" in {
    val expected = Seq("Hager, Frederick W., 1874-1958").map(nameOnlyAgent)
    assert(extractor.creator(json) === expected)
  }

  it should "return no contributors" in {
    // contributor is intentionally unmapped: all values in this harvest are
    // LSTA digitization funding statements, not contributing agents
    assert(extractor.contributor(json) === Seq())
  }

  it should "extract the correct publisher" in {
    val expected = Seq(
      "New York : The Jos. Morris Co.",
      "Mississippi State University Libraries (electronic version)"
    ).map(nameOnlyAgent)
    assert(extractor.publisher(json) === expected)
  }

  it should "extract the correct dataProvider" in {
    val expected = Seq("Mississippi State University Libraries.").map(nameOnlyAgent)
    assert(extractor.dataProvider(json) === expected)
  }

  it should "take the dataProvider from the institution the record says the item is housed at when lds02 is absent" in {
    val expected =
      Seq("Mississippi Department of Archives and History.").map(nameOnlyAgent)
    assert(extractor.dataProvider(cwrgm) === expected)
  }

  it should "not take a dataProvider from a relation the record does not say the item is housed at" in {
    // The same name is among this record's relations, and on its link label
    // and in its publisher, but nothing says what it is to the item.
    assert(extractor.dataProvider(cwrgmNoHousedStatement) === Seq())
  }

  it should "prefer lds02 for the dataProvider" in {
    val expected = Seq("The University of Mississippi").map(nameOnlyAgent)
    assert(extractor.dataProvider(egroveRightsLink) === expected)
  }

  it should "extract edmRights from a rights statement that ends with the URI" in {
    val expected = Seq(URI("http://rightsstatements.org/vocab/NoC-US/1.0/"))
    assert(extractor.edmRights(cwrgm) === expected)
  }

  it should "keep the wording beside a rights URI as rights" in {
    assert(extractor.rights(cwrgm) === Seq("NO COPYRIGHT - UNITED STATES"))
  }

  it should "extract edmRights from a rights statement that links to the URI" in {
    val expected = Seq(URI("http://rightsstatements.org/vocab/InC/1.0/"))
    assert(extractor.edmRights(egroveRightsLink) === expected)
  }

  it should "extract edmRights from a link written with single quotes" in {
    // Not a harvested record: no record in the December 2026 harvest has this form.
    val singleQuoted = Document(
      parse(
        """{"pnx": {"display": {"rights": [
          "<a href='http://rightsstatements.org/vocab/InC/1.0/'>In copyright</a>"
        ]}}}"""
      )
    )
    val expected = Seq(URI("http://rightsstatements.org/vocab/InC/1.0/"))
    assert(extractor.edmRights(singleQuoted) === expected)
  }

  it should "keep the whole statement as rights when the URI is inside it" in {
    val expected = Seq(
      "<a href=\"http://rightsstatements.org/vocab/InC/1.0/\" title=\"\">In copyright</a>. For permission to duplicate, repost, or otherwise re-use these images, please contact the Blues Archive."
    )
    assert(extractor.rights(egroveRightsLink) === expected)
  }

  it should "extract no edmRights from a statement without a rights URI" in {
    assert(extractor.edmRights(json) === Seq())
    assert(extractor.edmRights(egroveNoLink) === Seq())
  }

  it should "extract isShownAt from the record's link" in {
    val expected = Seq(
      "http://cdm17313.contentdm.oclc.org/cdm/ref/collection/mdah/id/10923"
    ).map(stringOnlyWebResource)
    assert(extractor.isShownAt(cwrgm) === expected)
  }

  it should "not build an isShownAt the record does not give" in {
    // The record's only URL is its thumbnail; the item's page number at
    // eGrove is not the number in the thumbnail or the OAI identifier.
    assert(extractor.isShownAt(egroveNoLink) === Seq())
  }

  it should "give notice of a dataProvider taken from the housed-at relation" in {
    val expected = Seq(
      MappingNotice(
        "dataProvider",
        "Derived from `Item housed at` relation",
        "Mississippi Department of Archives and History."
      )
    )
    // Its rights URI stands alone in the statement, so no edmRights notice.
    assert(extractor.notices(cwrgm) === expected)
  }

  it should "give notice of an edmRights URI found inside a rights statement" in {
    val expected = Seq(
      MappingNotice(
        "edmRights",
        "Extracted URI from rights statement",
        "http://rightsstatements.org/vocab/InC/1.0/"
      )
    )
    assert(extractor.notices(egroveRightsLink) === expected)
  }

  it should "give no notice when values are read from their own fields" in {
    assert(extractor.notices(json) === Seq())
    assert(extractor.notices(cwrgmNoHousedStatement) === Seq())
  }

  it should "log its notices as mapping warnings" in {
    val warnings = new JsonMapper()
      .map(cwrgm, extractor)
      .messages
      .filter(_.level == IngestLogLevel.warn)
      .map(m => (m.field, m.message, m.value))
    assert(
      warnings.contains(
        (
          "dataProvider",
          "Derived from `Item housed at` relation",
          "Mississippi Department of Archives and History."
        )
      )
    )
  }

}
