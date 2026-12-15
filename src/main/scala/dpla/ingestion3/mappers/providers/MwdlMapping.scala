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
  *     ("Emery County (UT) Archives"). VE has no such field. MWDL now names
  *     the record's source instead, which is the hosting repository
  *     ("Southern Utah University Digital Collections"). See [[dataProvider]].
  *   - `type`. Primo says only "other" for a quarter to a half of each source's
  *     records, and it is passed on as given. A type is not inferred from the
  *     file's media type, which says how an item was scanned, not what it is.
  *   - The IIIF manifest (`lln02`). The records give none, and none is
  *     constructed.
  *
  * WHAT MOVED: Classic's own fields for the rights URI (`lds13`) and extent
  * (`lds05`) are gone, but their values still arrive, inside `rights` and
  * `format`. See [[edmRights]] and [[extent]]. The place (`lds08`) and the
  * period (`lds09`) are now in `lds02` and `lds05`, which MWDL fills for
  * DPLA: see [[place]] and [[temporal]].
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
    * That includes an `originalsourceid` with nothing after its last colon:
    * the source code alone would be one id for every such record.
    */
  override def originalId(implicit data: Document[JValue]): ZeroToOne[String] =
    for {
      source <- display(data, "source").headOption.map(_.trim.toLowerCase)
      original <- extractStrings(
        unwrap(data) \ "pnx" \ "control" \ "originalsourceid"
      ).headOption.map(_.trim)
      recordId = original.substring(original.lastIndexOf(':') + 1).trim
      if source.nonEmpty && recordId.nonEmpty
    } yield source + recordId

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
    * times, once with the code "English" and once with "en". A three-letter
    * code is the language as ISO 639 names it, so the code is kept and the
    * forms that repeat it are left out:
    *
    *   - a name that is ISO 639's own name for a code in the same value. The
    *     name can be more than one form, since it is split at the same
    *     semicolons: "Spanish; Castilian; spa; es".
    *   - a one- or two-letter form just after a code. That one goes by
    *     position, because MWDL's short forms are not all ISO 639-1
    *     ("German; ger; ge").
    *
    * Nothing else is taken to be a repeat. A name that is not the name of a
    * code beside it is a language of its own, wherever it stands
    * ("American Sign Language; eng", "...; Mayan languages; myn; Kekchi"),
    * and a value with no code is kept in full.
    */
  override def language(data: Document[JValue]): Seq[SkosConcept] =
    display(data, "language")
      .flatMap { value =>
        val forms = value.splitAtDelimiter(";").toIndexedSeq
        def isCode(i: Int) = forms.isDefinedAt(i) && languageCode.matches(forms(i))
        val namesOfCodes = forms.indices
          .filter(isCode)
          .flatMap(i => MwdlMapping.languageNames.getOrElse(forms(i).toLowerCase, Set.empty[String]))
          .toSet
        // A three-letter name reads as a code ("Lao; lao; lo"). Where the same
        // letters are also there in lower case, that one is the code and
        // this one repeats it.
        def repeatsLowerCase(i: Int) =
          forms(i) != forms(i).toLowerCase && forms.contains(forms(i).toLowerCase)
        forms.indices.collect {
          case i if isCode(i) && !repeatsLowerCase(i) => forms(i)
          case i if isCode(i)                         => forms(i).toLowerCase
          case i if !(forms(i).length <= 2 && isCode(i - 1)) && !namesOfCodes(forms(i).toLowerCase) =>
            forms(i)
        }
      }
      .distinct
      .map(nameOnlyConcept)

  /** The places, which MWDL writes to `lds02` for DPLA (Teresa Hebron,
    * December 2026). Each source writes them its own way:
    *
    *   - "Ogden, Weber County, Utah, United States, http://sws.geonames.org/11788968, 41.22809, -111.96766"
    *   - "Farmington, Davis, Utah, United States https://www.geonames.org/5774662/farmington.html"
    *   - "Brigham City (Utah); Tremonton (Utah)"
    *   - "40.76078, -111.89105"
    *
    * A value is split at semicolons, as Classic's `lds08` was. In each part,
    * a link ends a place: what precedes it is the name, the link is the
    * place's `exactMatch`, and a latitude and longitude after it are the
    * coordinates. A part that is only a latitude and longitude is a place
    * with coordinates and no name. Anything else is a name, as given: that
    * includes a lone number, where a source gives the latitude and the
    * longitude as two values, since which is which is not said.
    *
    * UVU writes some values with no-break spaces, which are read as spaces.
    *
    * A value written as DCMI Box or Point ("northlimit=42.2; eastlimit=-110;
    * ...") is one place and is not split.
    *
    * They are not read from `coverage`, where the same places sit beside the
    * period and, for BYU, a note that the item is an electronic reproduction,
    * with nothing to say which value is which.
    */
  override def place(data: Document[JValue]): ZeroToMany[DplaPlace] =
    display(data, "lds02")
      .map(_.replace('\u00a0', ' '))
      .flatMap(value =>
        if (dcmiEncoded.findFirstIn(value).isDefined) Seq(value.trim)
        else value.splitAtDelimiter(";").toSeq
      )
      .flatMap(placesIn)
      .distinct

  /** The places one part of an `lds02` value names: see [[place]]. */
  private def placesIn(part: String): Seq[DplaPlace] = {
    def named(text: String): Option[String] =
      Some(placeEdges.replaceAllIn(text, "")).filter(_.nonEmpty)

    part match {
      case coordinatesOnly(lat, long) =>
        Seq(DplaPlace(coordinates = Some(s"$lat, $long")))
      case _ =>
        val links = linkedPlace.findAllMatchIn(part).toSeq
        val linked = links.map(link =>
          DplaPlace(
            name = named(link.group(1)),
            coordinates = Option(link.group(3)).map(lat => s"$lat, ${link.group(4)}"),
            exactMatch = Seq(URI(link.group(2)))
          )
        )
        val rest = named(part.substring(links.lastOption.fold(0)(_.end)))
        linked ++ rest.map(nameOnlyPlace)
    }
  }

  /** The periods, which MWDL writes to `lds05` for DPLA (Teresa Hebron,
    * December 2026): "1973", "Brimhall Era 1904-1921;", "1923-1928;
    * 1945-1958". A value is split at semicolons and each part is a period, as
    * given. Like the places, they are not read from `coverage`.
    *
    * The exception is a value that is nothing but consecutive years ("1877;
    * 1878; ... 1929", as Weber State's arrive): Primo has written a range out
    * year by year, and it is one period, "1877-1929". See
    * [[collapseYearRange]], which the date uses for the same reason.
    */
  override def temporal(data: Document[JValue]): ZeroToMany[EdmTimeSpan] =
    display(data, "lds05")
      .flatMap { value =>
        val parts = value.splitAtDelimiter(";").toSeq.map(stringOnlyTimeSpan)
        val collapsed = collapseYearRange(value)
        if (parts.size > 1 && collapsed != stringOnlyTimeSpan(value)) Seq(collapsed) else parts
      }
      .distinct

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

  /** The labels [[dataProvider]] reads; a test substitutes others. */
  protected def dataProviderLabels: Map[String, String] =
    MwdlMapping.dataProviders

  /** The institution MWDL names for the record's source: the label MWDL's own
    * site shows for the code in `pnx.display.source` ("DIGCOLL_SUU_13" is
    * shown as "Southern Utah University Digital Collections"). MWDL said to
    * map it from there (Teresa Hebron, December 2026); the record carries the
    * code only, so the labels are kept in [[MwdlMapping.dataProviders]].
    *
    * This names the hosting repository. Classic named the contributing
    * institution, in `lds03` ("Emery County (UT) Archives"), which no VE field
    * carries: `publisher` sometimes has it, but is free text and often someone
    * else.
    *
    * A record whose code is not in the table gets no data provider and
    * FAILS MAPPING for want of a required field. That is the intent: it is
    * not published under a code or a guessed name.
    */
  override def dataProvider(data: Document[JValue]): ZeroToMany[EdmAgent] =
    display(data, "source").headOption
      .flatMap(code => dataProviderLabels.get(code.trim))
      .map(nameOnlyAgent)
      .toSeq

  /** The Northwest Digital Heritage tag, set from the data provider's name as
    * it was for Classic.
    */
  override def tags(data: Document[JValue]): ZeroToMany[URI] =
    dataProvider(data).flatMap(_.name).flatMap(_.applyNwdhTags)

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
    * A semicolon ends a URI: two written with one between them are two. So
    * does a quotation mark, straight or curly, single or double.
    */
  override def edmRights(data: Document[JValue]): ZeroToMany[URI] =
    rightsValues(data)
      .flatMap(rightsUriInText.findAllIn(_))
      .map(trailingPunctuation.replaceFirstIn(_, ""))
      .distinct
      .map(URI)

  /** The record's own page at the contributing repository, from the field
    * MWDL asked DPLA to link by (`delivery.electronicServices.serviceUrl`,
    * Teresa Hebron, December 2026). It is the same address as the record's
    * `addlink` link, on every one of 923,460 records compared.
    *
    * A VE record that Primo has merged with duplicates lists every member's
    * service. The record's own is the first: it is the one whose id is this
    * record's `originalsourceid`, in every record examined.
    */
  override def isShownAt(data: Document[JValue]): ZeroToMany[EdmWebResource] =
    (unwrap(data) \ "delivery" \ "electronicServices").children
      .flatMap(service => extractStrings(service \ "serviceUrl"))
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

  // Helper methods
  private def display(data: Document[JValue], field: String): Seq[String] =
    extractStrings(unwrap(data) \ "pnx" \ "display" \ field)

  private def links(data: Document[JValue]): Seq[JValue] =
    (unwrap(data) \ "delivery" \ "link").children

  private def rightsValues(data: Document[JValue]): Seq[String] =
    display(data, "rights").map(_.trim).filter(_.nonEmpty)

  private val languageCode = "[A-Za-z]{3}".r
  private val decimal = """-?\d{1,3}\.\d+"""
  private val dcmiEncoded = """\b[a-z]+limit=|\b(?:north|east)=""".r
  // "40.76078, -111.89105", and with a space or a slash for the comma.
  private val coordinatesOnly = s"""\\s*($decimal)\\s*[,/\\s]\\s*($decimal)[\\s,]*""".r
  // What precedes a link, the link, and the latitude and longitude after it
  // where there are both.
  private val linkedPlace =
    s"""(?s)(.*?)(https?://[^\\s,;]+)(?:[\\s,]+($decimal)\\s*,\\s*($decimal))?""".r
  private val placeEdges = """^[\s,]+|[\s,]+$""".r
  private val trailingPunctuation = "[.,;:)\\]]+$".r
  private val rightsUriInText =
    """https?://(?:www\.)?(?:rightsstatements\.org|creativecommons\.org)/[^\s"'<>;\u2018\u2019\u201C\u201D]+""".r

  def agent: EdmAgent = EdmAgent(
    name = Some("Mountain West Digital Library"),
    uri = Some(URI("http://dp.la/api/contributor/mwdl"))
  )
}

object MwdlMapping {

  /** ISO 639's names for each three-letter language code, lower-cased, from
    * the lists the language enrichment reads. A name ISO writes with a
    * semicolon ("Spanish; Castilian") is held whole and in its parts, as a
    * value split at semicolons will present it.
    */
  lazy val languageNames: Map[String, Set[String]] =
    Seq("iso639-2.csv", "iso639-3.csv", "deduped-iso639x.csv")
      .flatMap { file =>
        val source = scala.io.Source.fromInputStream(getClass.getResourceAsStream(s"/languages/$file"), "UTF-8")
        try source.getLines().filterNot(_.startsWith("#")).map(_.split(",", 2)).toVector
        finally source.close()
      }
      .collect { case Array(code, name) if code.trim.length == 3 => code.trim.toLowerCase -> name.trim.toLowerCase }
      .groupMap(_._1)(_._2)
      .map { case (code, names) => code -> names.flatMap(name => name +: name.split(";").map(_.trim).toSeq).filter(_.nonEmpty).toSet }

  /** The name MWDL's site shows for each `pnx.display.source` code, which is
    * the record's data provider.
    *
    * This is MWDL's list, code and label, as Teresa Hebron sent it in
    * December 2026. It has to be kept in step with MWDL: a record whose code
    * is not here fails mapping. Each label is also what follows "Display
    * resource from" on every record's link, on all 2.1 million links compared.
    *
    * Oregon Digital and Utah State are on no record in the view at present;
    * MWDL expects to harvest them again.
    *
    * MWDL's three finding-aid sources are left out on purpose: MWDL does not
    * want them in DPLA (they were kept out of the Classic feed), so their
    * records -- `DIGCOLL_BYU_25`, `DIGCOLL_OCA_30` (which MWDL's list calls
    * `DIGCOLL_OCA_30_USU`) and `DIGCOLL_OCA_30_UU`, all of type "collection"
    * -- fail mapping here.
    */
  val dataProviders: Map[String, String] = Map(
    "DIGCOLL_UUU_11" -> "University of Utah J. Willard Marriott Digital Library",
    "DIGCOLL_BYU_12" -> "Brigham Young University Digital Collections",
    "DIGCOLL_SUU_13" -> "Southern Utah University Digital Collections",
    "DIGCOLL_UNL_14" -> "University of Nevada, Las Vegas Digital Collections",
    "DIGCOLL_UNR_15" -> "University of Nevada, Reno Digital Collections",
    "DIGCOLL_USU_16" -> "Utah State University Digital History Collections",
    "DIGCOLL_WSU_18" -> "Weber State University Stewart Library Digital Collections",
    "DIGCOLL_UVU_19" -> "Utah Valley University Digital Archives",
    "DIGCOLL_ORE_47" -> "Oregon Digital"
  )
}
