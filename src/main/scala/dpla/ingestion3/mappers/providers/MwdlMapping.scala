package dpla.ingestion3.mappers.providers

import dpla.ingestion3.enrichments.normalizations.StringNormalizationUtils._
import dpla.ingestion3.enrichments.normalizations.filters.{
  DigitalSurrogateBlockList,
  ExtentIdentificationList,
  FormatTypeValuesBlockList
}
import dpla.ingestion3.enrichments.TaggingUtils._
import dpla.ingestion3.mappers.utils.{
  Document,
  JsonExtractor,
  JsonMapping,
  PrimoVeMapping
}
import dpla.ingestion3.model.DplaMapData._
import dpla.ingestion3.model._
import dpla.ingestion3.utils.Utils
import org.json4s.JValue
import org.json4s.JsonDSL._

/** Mountain West Digital Library, as served by Primo VE since August 2026.
  *
  * The records are JSON PNX from the Primo Search API. They replace the Primo
  * Classic XML this mapping read before, and the layout is different enough that
  * little carried over field for field. First drafted by Zoe Spiegelhoff in
  * August 2026; revised in December 2026 against the VE records then retrieved
  * (seven of the view's ten sources), each paired with its Classic original.
  *
  * WHAT DID NOT CARRY OVER:
  *
  *   - `dataProvider`. Classic had the contributing institution in `lds03`
  *     ("Emery County (UT) Archives"). VE has no such field. What is mapped is
  *     PROVISIONAL until MWDL says where the value now lives; see
  *     [[dataProvider]].
  *   - `type`. Primo says only "other" for a quarter to a half of each source's
  *     records, and it is passed on as given. A type is not inferred from the
  *     file's media type, which says how an item was scanned, not what it is.
  *   - The IIIF manifest (`lln02`). The records give none, and none is
  *     constructed.
  *
  * WHAT MOVED: Classic's own fields for the rights URI (`lds13`), extent
  * (`lds05`), place (`lds08`) and period (`lds09`) are gone, but their values
  * still arrive, inside `rights`, `format` and `coverage`. See [[edmRights]],
  * [[extent]], [[place]] and [[temporal]].
  */
class MwdlMapping
    extends JsonMapping
    with JsonExtractor
    with PrimoVeMapping {

  override val enforceDuplicateIds: Boolean = false

  // Extent statements are taken out of format and reported as extent.
  val formatBlockList: Set[String] =
    DigitalSurrogateBlockList.termList ++
      FormatTypeValuesBlockList.termList ++
      ExtentIdentificationList.termList

  // ID minting functions
  override def useProviderName: Boolean = true

  override def getProviderName: Option[String] = Some("mwdl")

  /** The record id MWDL's records had in Primo Classic, rebuilt from the VE
    * record, so that DPLA ids survive the migration.
    *
    * A DPLA id is `md5("mwdl--" + originalId)`. In Classic the id was the
    * source code followed by the source's own record id --
    * `digcoll_byu_12` + `HuntBag/4343`. VE renumbered every record
    * (`alma99...`), but both halves are still in it: `display.source` holds the
    * source code (upper-cased), and `control.originalsourceid` ends with the
    * source's record id (`oai:contentdm.lib.byu.edu:HuntBag/4343`).
    *
    * Using the VE record id here instead would change every MWDL DPLA id.
    *
    * A record missing either half gets no id and fails mapping, which is the
    * intent: it must not be published under an id that will not be stable.
    */
  override def originalId(implicit data: Document[JValue]): ZeroToOne[String] =
    for {
      source <- display(data, "source").headOption.map(_.trim.toLowerCase)
      original <- extractStrings(
        unwrap(data) \ "pnx" \ "control" \ "originalsourceid"
      ).headOption.map(_.trim)
      if source.nonEmpty && original.nonEmpty
    } yield source + original.substring(original.lastIndexOf(':') + 1)

  // SourceResource mapping

  /** `addtitle` is the collection the old `lfc01` facet named. `ispartof`
    * carries the dc:isPartOf statement, which for most sources is a narrower
    * collection and was also in `lfc01` for some of them.
    */
  override def collection(data: Document[JValue]): Seq[DcmiTypeCollection] =
    (display(data, "addtitle") ++ display(data, "ispartof")).distinct
      .map(nameOnlyCollection)

  override def contributor(data: Document[JValue]): Seq[EdmAgent] =
    display(data, "contributor")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyAgent)

  override def creator(data: Document[JValue]): Seq[EdmAgent] =
    display(data, "creator")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyAgent)

  override def date(data: Document[JValue]): Seq[EdmTimeSpan] =
    display(data, "creationdate").map(collapseYearRange)

  override def description(data: Document[JValue]): Seq[String] =
    display(data, "description").map(_.limitCharacters(1000))

  /** Classic had extent in a field of its own (`lds05`). VE delivers the same
    * statements among the `format` values -- "6133 x 5036 pixels", "4 pages" --
    * so the ones that read as extent are picked out here and left out of
    * [[format]].
    */
  override def extent(data: Document[JValue]): ZeroToMany[String] =
    display(data, "format").map(_.extractExtents).filter(_.nonEmpty)

  override def format(data: Document[JValue]): ZeroToMany[String] =
    display(data, "format")
      .map(_.applyBlockFilter(formatBlockList))
      .filter(_.nonEmpty)

  override def identifier(data: Document[JValue]): Seq[String] =
    pnxIdentifiers(display(data, "identifier"))

  /** One value often names a language three ways: "English; eng; en".
    *
    * The language enrichment resolves each form separately and keeps what it
    * was given as the code, so mapping all three would publish English three
    * times, once with the code "English" and once with "en". Where a value
    * includes three-letter codes, those are the language as ISO 639 names it
    * and the other forms repeat them, so only the codes are kept. A value with
    * no such code ("English; American Sign Language") is kept in full.
    */
  override def language(data: Document[JValue]): Seq[SkosConcept] =
    display(data, "language")
      .flatMap { value =>
        val forms = value.splitAtDelimiter(";").toSeq
        val codes = forms.filter(languageCode.matches)
        if (codes.nonEmpty) codes else forms
      }
      .distinct
      .map(nameOnlyConcept)

  /** `coverage` is dc:coverage: places and periods in one field, plus, for BYU,
    * a note that the item is an electronic reproduction. Classic had places
    * alone in `lds08`.
    *
    * A value that opens with a digit is a period ("1960s (1960 - 1969)",
    * "1933-1942") and goes to [[temporal]]; anything else is a place.
    */
  override def place(data: Document[JValue]): Seq[DplaPlace] =
    coverage(data).filterNot(isPeriod).map(nameOnlyPlace)

  override def temporal(data: Document[JValue]): ZeroToMany[EdmTimeSpan] =
    coverage(data).filter(isPeriod).map(stringOnlyTimeSpan)

  // publisher is deliberately unmapped, as it was for Classic. `display.publisher`
  // is almost always the holding repository under one of several spellings
  // ("Brigham Young University Hawaii" on over 40% of the records examined) or
  // a credit line ("Digitized by: Sherratt Library, Southern Utah University");
  // original publishers are a small minority and cannot be told apart.

  override def relation(data: Document[JValue]): ZeroToMany[LiteralOrUri] =
    display(data, "relation")
      .flatMap(_.splitAtDelimiter(";"))
      .map(eitherStringOrUri)

  /** Every rights statement as the source wrote it, whole, including one that
    * is nothing but a URI. Classic's mapping published them all too.
    */
  override def rights(data: Document[JValue]): ZeroToMany[String] =
    rightsValues(data)

  override def subject(data: Document[JValue]): Seq[SkosConcept] =
    display(data, "subject")
      .flatMap(_.splitAtDelimiter(";"))
      .map(nameOnlyConcept)

  override def title(data: Document[JValue]): Seq[String] =
    display(data, "title")

  override def `type`(data: Document[JValue]): Seq[String] =
    display(data, "type").map(primoResourceType)

  // OreAggregation
  override def dplaUri(data: Document[JValue]): ZeroToOne[URI] =
    mintDplaItemUri(data)

  /** PROVISIONAL. The name of the repository the record is served from, taken
    * from the label on the record's own link: "Display resource from
    * University of Nevada, Las Vegas Digital Collections".
    *
    * This is coarser than what Classic gave. `lds03` named the contributing
    * institution, so a record hosted by Southern Utah University for the Emery
    * County Archives said "Emery County (UT) Archives"; this says "Southern
    * Utah University Digital Collections". No VE field carries the old value:
    * `publisher` is free text ("Digitized by: Emery County Archives") and is
    * often someone else entirely. MWDL has to expose the institution before
    * this can be right.
    */
  override def dataProvider(data: Document[JValue]): ZeroToMany[EdmAgent] =
    ownLinks(data)
      .flatMap(link => extractStrings(link \ "displayLabel"))
      .map(linkLabelPrefix.replaceFirstIn(_, "").trim)
      .filter(_.nonEmpty)
      .take(1)
      .map(nameOnlyAgent)

  /** The rightsstatements.org or Creative Commons URI a rights statement
    * gives, whether it is the whole value or sits inside the sentence ("In
    * Copyright - Educational Use Permitted: http://rightsstatements.org/...").
    *
    * This continues what was published before the migration. Classic had a
    * field, `lds13`, that MWDL filled by pulling the link out of each rights
    * statement, and the old mapping sent it to edmRights: 396,552 of 1,161,185
    * records carried a rights URI in June 2026. VE has no such field, but the
    * statements are unchanged, so the same URI is read from the same place.
    * Matching only a value that is wholly a URI would have dropped it from
    * every Reno, Weber and UVU record that had one.
    *
    * Only links to those two sites are candidates; a statement's other links
    * (a reproductions page, a contact address) are not rights URIs. What is
    * found is handed on as found, so the shared edmRights normalization and
    * validation still report an `https`, a `www` or an unknown statement.
    */
  override def edmRights(data: Document[JValue]): ZeroToMany[URI] =
    rightsValues(data)
      .flatMap(rightsUriInText.findAllIn(_))
      .map(trailingPunctuation.replaceFirstIn(_, ""))
      .distinct
      .map(URI)

  /** The record's own page at the contributing repository.
    *
    * A VE record that Primo has merged with duplicates lists every member's
    * link. The record's own is the first: it is the one whose id is this
    * record's `originalsourceid`, in every record examined.
    */
  override def isShownAt(data: Document[JValue]): ZeroToMany[EdmWebResource] =
    ownLinks(data)
      .flatMap(link => extractStrings(link \ "linkURL"))
      .take(1)
      .map(stringOnlyWebResource)

  override def originalRecord(data: Document[JValue]): ExactlyOne[String] =
    Utils.formatJson(data)

  /** The record's own thumbnail: the first, for the same reason as
    * [[isShownAt]].
    *
    * A link to one of MWDL's own site images is not a thumbnail of the item.
    * Every University of Nevada, Reno record carries the university's logo in
    * this position.
    */
  override def preview(data: Document[JValue]): ZeroToMany[EdmWebResource] =
    links(data)
      .filter(link =>
        extractString(link \ "linkType").exists(_.endsWith("thumbnail"))
      )
      .flatMap(link => extractStrings(link \ "linkURL"))
      .take(1)
      .filterNot(_.contains("//mwdl.org/wp-content/"))
      .map(stringOnlyWebResource)

  override def provider(data: Document[JValue]): ExactlyOne[EdmAgent] = agent

  override def sidecar(data: Document[JValue]): JValue =
    ("prehashId" -> buildProviderBaseId()(data)) ~ ("dplaId" -> mintDplaId(
      data
    ))

  override def tags(data: Document[JValue]): ZeroToMany[URI] =
    dataProvider(data)
      .flatMap(p => p.name)
      .flatMap(_.applyNwdhTags)

  // Helper methods
  private def display(data: Document[JValue], field: String): Seq[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ field)

  private def links(data: Document[JValue]): Seq[JValue] =
    (unwrap(data) \ "delivery" \ "link").children

  /** Links to the item itself, as opposed to its thumbnail. */
  private def ownLinks(data: Document[JValue]): Seq[JValue] =
    links(data).filter(link =>
      extractString(link \ "linkType").contains("addlink")
    )

  private def rightsValues(data: Document[JValue]): Seq[String] =
    display(data, "rights").map(_.trim).filter(_.nonEmpty)

  private val languageCode = "[A-Za-z]{3}".r
  private val linkLabelPrefix = "(?i)^display resource from\\s+".r
  private val trailingPunctuation = "[.,;:)\\]]+$".r
  private val reproductionNote = "(?i)electronic (reproduction|version)".r
  private val rightsUriInText =
    """https?://(?:www\.)?(?:rightsstatements\.org|creativecommons\.org)/[^\s"<>]+""".r

  private def coverage(data: Document[JValue]): Seq[String] =
    display(data, "coverage")
      .flatMap(_.splitAtDelimiter(";"))
      .filterNot(reproductionNote.matches)

  private def isPeriod(value: String): Boolean =
    value.headOption.exists(_.isDigit)

  def agent: EdmAgent = EdmAgent(
    name = Some("Mountain West Digital Library"),
    uri = Some(URI("http://dp.la/api/contributor/mwdl"))
  )
}
