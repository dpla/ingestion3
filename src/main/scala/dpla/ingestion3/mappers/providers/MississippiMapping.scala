package dpla.ingestion3.mappers.providers

import dpla.ingestion3.enrichments.normalizations.StringNormalizationUtils._
import dpla.ingestion3.enrichments.normalizations.filters.ExtentIdentificationList
import dpla.ingestion3.mappers.utils._
import dpla.ingestion3.messages.IngestMessageTemplates
import dpla.ingestion3.model.DplaMapData.{
  AtLeastOne,
  ExactlyOne,
  ZeroToMany,
  ZeroToOne
}
import dpla.ingestion3.model._
import dpla.ingestion3.utils.Utils
import org.json4s.JsonDSL._
import org.json4s._

class MississippiMapping
    extends JsonMapping
    with JsonExtractor
    with IngestMessageTemplates {

  val formatBlockList: Set[String] = ExtentIdentificationList.termList

  override val warnMissingEdmRights: Boolean = true

  // ID minting functions
  override def useProviderName: Boolean = true

  override def getProviderName: Option[String] = Some("mississippi")

  // TODO confirm this is the most stable identifier for these records
  override def originalId(implicit data: Document[JValue]): ZeroToOne[String] =
    extractString(unwrap(data) \ "@id")

  // OreAggregation

  /** The contributing institution: `lds02`, or failing that the institution
    * the record itself says the item is housed at.
    *
    * The Civil War and Reconstruction Governors of Mississippi collection has
    * no `lds02`; its relations carry the pair "Mississippi Department of
    * Archives and History." and "Item housed at Mississippi Department of
    * Archives and History.". The name is taken, as written, only when the
    * second statement is there to say what it is. Nothing is read out of the
    * link label or the publisher, which name the host and other parties.
    */
  override def dataProvider(data: Document[JValue]): ZeroToMany[EdmAgent] = {
    val named = namedContributor(data)
    (if (named.nonEmpty) named else housedAt(data)).map(nameOnlyAgent)
  }

  /** A warning for each value that was not simply read from its field: a
    * dataProvider taken from the housed-at relation, and an edmRights URI
    * found inside the wording of a rights statement.
    */
  override def notices(data: Document[JValue]): Seq[MappingNotice] = {
    val housed =
      if (namedContributor(data).nonEmpty) Nil
      else
        housedAt(data).map(
          MappingNotice("dataProvider", "Derived from `Item housed at` relation", _)
        )
    val segments = rightsValues(data).toSet
    val embedded = rightsUrisInText(data)
      .filterNot(segments)
      .map(MappingNotice("edmRights", "Extracted URI from rights statement", _))
    housed ++ embedded
  }

  // TODO ask provider to include collection name (e.g. "Canton Data Photographic
  // Collection") in their Primo export — it is displayed on their CDM item pages
  // but does not appear in the harvested PNX data. Map to collection once available.

  override def dplaUri(data: Document[JValue]): ZeroToOne[URI] =
    mintDplaItemUri(data)

  /** The rightsstatements.org or Creative Commons URI a rights statement
    * gives, whether it stands alone ("IN COPYRIGHT;
    * http://rightsstatements.org/vocab/InC/1.0/") or is the target of a link
    * in the sentence (`<a href="http://rightsstatements.org/vocab/InC/1.0/">In
    * copyright</a>. For permission to ...`). Only a URI the statement contains
    * is used; wording alone is never turned into one. What is found is handed
    * on as found, for the shared edmRights normalization and validation.
    */
  override def edmRights(data: Document[JValue]): ZeroToMany[URI] =
    rightsUrisInText(data).map(URI)

  // Some eGrove records have an empty availabilityLinksUrl; fall back to the
  // URL embedded in pnx.display.identifier ($$Cdcidentifier$$V<url> format).
  override def isShownAt(data: Document[JValue]): ZeroToMany[EdmWebResource] = {
    val fromDelivery = extractStrings(unwrap(data) \ "delivery" \ "availabilityLinksUrl")
      .filter(_.nonEmpty)
    if (fromDelivery.nonEmpty)
      fromDelivery.map(stringOnlyWebResource)
    else
      parsedIdentifiers(data).filter(_.startsWith("http")).map(stringOnlyWebResource)
  }

  override def preview(data: Document[JValue]): ZeroToMany[EdmWebResource] = {
    (unwrap(data) \ "delivery" \ "link")
      .filter(node =>
        extractString(node \ "displayLabel")
          .getOrElse("")
          .equalsIgnoreCase("thumbnail")
      )
      .flatMap(node => extractStrings(node \ "linkURL"))
      .map(stringOnlyWebResource)
  }

  override def originalRecord(data: Document[JValue]): ExactlyOne[String] =
    Utils.formatJson(data)

  override def provider(data: Document[JValue]): ExactlyOne[EdmAgent] = agent

  override def sidecar(data: Document[JValue]): JValue =
    ("prehashId", buildProviderBaseId()(data)) ~ ("dplaId", mintDplaId(data))

  // SourceResource
  override def creator(data: Document[JValue]): ZeroToMany[EdmAgent] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "creator")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyAgent)

  // contributor intentionally unmapped: all values in this harvest are LSTA
  // digitization funding statements, not contributing agents. TODO: ask the
  // provider to remove this from their Primo export.

  override def description(data: Document[JValue]): ZeroToMany[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "description")

  override def format(data: Document[JValue]): ZeroToMany[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "format")

  override def identifier(data: Document[JValue]): ZeroToMany[String] =
    parsedIdentifiers(data)

  override def language(data: Document[JValue]): ZeroToMany[SkosConcept] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "language")
      .map(nameOnlyConcept)

  override def place(data: Document[JValue]): ZeroToMany[DplaPlace] = {
    val fromLds14 = extractStrings(unwrap(data) \ "pnx" \ "display" \ "lds14")
    // coverage mixes temporal values (e.g. "1940s (1940-1949)") and geographic
    // values (e.g. "Canton (Miss.)"). Geographic values are identified by a
    // state abbreviation pattern: word(s) followed by (Abbrev.)
    val fromCoverage = extractStrings(unwrap(data) \ "pnx" \ "display" \ "coverage")
      .flatMap(_.splitAtDelimiter(";"))
      .filter(_.matches(".*\\([A-Z][a-z]+\\.\\)"))
    (fromLds14 ++ fromCoverage).distinct.map(nameOnlyPlace)
  }

  override def publisher(data: Document[JValue]): ZeroToMany[EdmAgent] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "publisher")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyAgent)

  override def rights(data: Document[JValue]): ZeroToMany[String] =
    rightsValues(data).filterNot(isRightsUri)

  override def subject(data: Document[JValue]): ZeroToMany[SkosConcept] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "subject")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyConcept)

  override def date(data: Document[JValue]): ZeroToMany[EdmTimeSpan] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "creationdate")
      .map(collapseYearRange)

  override def title(data: Document[JValue]): AtLeastOne[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "title")

  override def `type`(data: Document[JValue]): ZeroToMany[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "type")
      .map {
        case "text_resource"         => "text"
        case "score"                 => "notated music"
        case "newspaper"             => "periodical"
        case "database"              => "dataset"
        case "dissertation"          => "text"
        case "conference_proceeding" => "text"
        case "reference_entry"       => "text"
        case other                   => other
      }

  /** Collapses a semicolon-delimited list of individual years (as Primo
    * sometimes expands date ranges) into a single "begin-end" string.
    * If the parts are not all 4-digit years, returns the original string
    * unchanged.
    */
  private def collapseYearRange(raw: String): EdmTimeSpan = {
    val parts = raw.split(";").map(_.trim).filter(_.nonEmpty)
    val years = parts.collect { case p if p.matches("[0-9]{4}") => p.toInt }
    val sortedDistinct = years.distinct.sorted
    val isContinuousRange =
      years.length > 1 &&
        years.length == parts.length &&
        sortedDistinct.last - sortedDistinct.head + 1 == sortedDistinct.length
    if (isContinuousRange)
      stringOnlyTimeSpan(s"${sortedDistinct.head}-${sortedDistinct.last}")
    else
      stringOnlyTimeSpan(raw)
  }

  private val primoIdentifierRegex = "\\$\\$C[^$]+\\$\\$V".r

  private def parsedIdentifiers(data: Document[JValue]): Seq[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "identifier")
      .flatMap(_.splitAtDelimiter(";"))
      .map(primoIdentifierRegex.replaceAllIn(_, "").trim)
      .filter(_.nonEmpty)

  private val rightsUriInText =
    """https?://(?:www\.)?(?:rightsstatements\.org|creativecommons\.org)/[^\s"'<>;]+""".r

  private val otherRelationship = "$$Cother_relationship$$V"
  private val housedAtPrefix = "Item housed at "

  /** Relations that another relation of the same record says the item is
    * housed at. See [[dataProvider]].
    */
  private def housedAt(data: Document[JValue]): Seq[String] = {
    val relations =
      extractStrings(unwrap(data) \ "pnx" \ "display" \ "relation")
        .filter(_.startsWith(otherRelationship))
        .map(_.stripPrefix(otherRelationship).trim)
    relations.filter(name => relations.contains(housedAtPrefix + name)).distinct
  }

  private def namedContributor(data: Document[JValue]): Seq[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "lds02")

  private def rightsUrisInText(data: Document[JValue]): Seq[String] =
    rightsText(data).flatMap(rightsUriInText.findAllIn(_)).distinct

  private def isRightsUri(v: String): Boolean =
    rightsUriInText.pattern.matcher(v).lookingAt()

  private def rightsText(data: Document[JValue]): Seq[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ "rights")

  private def rightsValues(data: Document[JValue]): Seq[String] =
    rightsText(data).flatMap(_.splitAtDelimiter(";"))

  def agent: EdmAgent = EdmAgent(
    name = Some("Mississippi Digital Library"),
    uri = Some(URI("http://dp.la/api/contributor/mississippi-digital-library"))
  )
}