package dpla.ingestion3.mappers.providers

import dpla.ingestion3.mappers.utils.Document
import dpla.ingestion3.model._
import dpla.ingestion3.utils.FlatFileIO
import org.json4s.JsonAST.JValue
import org.json4s.jackson.JsonMethods._
import org.scalatest.flatspec.AnyFlatSpec

/** Runs against eight records as the Primo VE Search API returned them in
  * December 2026, one or two from each source then retrieved. `/mwdl.json`
  * holds them keyed by a short name.
  */
class MwdlMappingTest extends AnyFlatSpec {

  val extractor = new MwdlMapping

  private val records: JValue =
    parse(new FlatFileIO().readFileAsString("/mwdl.json"))

  private def record(name: String): Document[JValue] = {
    val found = records \ name
    assert(found != org.json4s.JNothing, s"no fixture record named $name")
    Document(found)
  }

  /** A record with nothing but one display field. */
  private def withDisplay(field: String, values: String*): Document[JValue] =
    Document(
      parse(
        s"""{"pnx": {"display": {"$field": [${values.map(v => "\"" + v + "\"").mkString(", ")}]}}}"""
      )
    )

  private val profile = new dpla.ingestion3.profiles.MwdlProfile()

  /** The fields the whole mapping reports an error on, for a record. */
  private def errorFields(record: Document[JValue]): Seq[String] =
    profile
      .mapOreAggregation(compact(render(record.get)))
      .messages
      .filter(_.level == "error")
      .map(_.field)

  private val unlv = record("unlv")
  private val suu = record("suu")
  private val byu = record("byu")
  private val byuDedup = record("byu_dedup")
  private val weber = record("weber")
  private val uvu = record("uvu")
  private val utah = record("utah_rs")
  private val reno = record("reno")

  /** Each fixture record's Primo Classic record id, and the DPLA id it was
    * published under in the June 2026 snapshot
    * (`s3://dpla-master-dataset/mwdl/jsonl/20260602_145727-...`).
    */
  private val published = Seq(
    ("unlv", "digcoll_unl_14node-332179", "748b8389246390da5a6fa224f09902bc"),
    ("suu", "digcoll_suu_13Emery/661", "203531328adf5729dbdada39ab957ac3"),
    ("byu", "digcoll_byu_12BYUICampus/2308", "f56040ffe5aa3c229db5d5f8049f0d69"),
    (
      "byu_dedup",
      "digcoll_byu_12BYUICampus/2223",
      "cc93af9e01528d21a41c13e34c9583bc"
    ),
    ("weber", "digcoll_wsu_18wsu_rbs/143481", "cc8e566894485b28b2f645068e3ecb2c"),
    ("uvu", "digcoll_uvu_19SLCfire/4480", "131ce3ba791208b03bc62d5214575dd0"),
    ("utah_rs", "digcoll_uuu_11uum_map/961952", "1f495dfb85ac785626f385b11a97da80"),
    ("reno", "digcoll_unr_15node-16503", "a918c567c9da2d2ddf1f83ccb3184cd3")
  )

  "MwdlMapping" should "use the provider short name when minting DPLA ids" in {
    assert(extractor.useProviderName)
    assert(extractor.getProviderName === Some("mwdl"))
  }

  // ID continuity. If any of these fail, MWDL's DPLA ids are about to change.
  it should "rebuild the Primo Classic record id as the original id" in
    published.foreach { case (name, classicId, _) =>
      assert(extractor.originalId(record(name)) === Some(classicId), name)
    }

  it should "mint the DPLA id each record was published under before the migration" in
    published.foreach { case (name, _, dplaId) =>
      assert(
        extractor.dplaUri(record(name)) ===
          Some(URI(s"http://dp.la/api/items/$dplaId")),
        name
      )
    }

  it should "keep the whole original source id when it has no colon" in {
    val record = Document(
      parse(
        """{"pnx": {"control": {"originalsourceid": ["80444/xv802935"]},
          |         "display": {"source": ["DIGCOLL_OCA_30"]}}}""".stripMargin
      )
    )
    assert(extractor.originalId(record) === Some("digcoll_oca_3080444/xv802935"))
  }

  it should "take only what follows the last colon of the original source id" in {
    val record = Document(
      parse(
        """{"pnx": {"control": {"originalsourceid":
          |           ["oai:archives.lib.byu.edu::/repositories/14/resources/130"]},
          |         "display": {"source": ["DIGCOLL_BYU_25"]}}}""".stripMargin
      )
    )
    assert(
      extractor.originalId(record) ===
        Some("digcoll_byu_25/repositories/14/resources/130")
    )
  }

  it should "give no original id to a record missing its source or original source id" in {
    val noSource = Document(
      parse("""{"pnx": {"control": {"originalsourceid": ["oai:x:a/1"]}, "display": {}}}""")
    )
    val noOriginal = Document(
      parse("""{"pnx": {"control": {}, "display": {"source": ["DIGCOLL_BYU_12"]}}}""")
    )
    assert(extractor.originalId(noSource) === None)
    assert(extractor.originalId(noOriginal) === None)
    assert(extractor.dplaUri(noSource) === None)
  }

  it should "map the collection from addtitle and ispartof" in {
    assert(
      extractor.collection(suu) ===
        Seq("Emery County (UT) History Photographs").map(nameOnlyCollection)
    )
    assert(
      extractor.collection(unlv) === Seq(
        "University of Nevada, Las Vegas Digital Collections",
        "Fred and Maurine Wilson Photograph Collection"
      ).map(nameOnlyCollection)
    )
  }

  it should "map the title" in
    assert(extractor.title(suu) === Seq("Building the Emery Canal"))

  it should "map the date" in {
    assert(extractor.date(weber) === Seq("1972-11-02").map(stringOnlyTimeSpan))
    assert(extractor.date(suu) === Seq())
  }

  it should "collapse a date range Primo has expanded into single years" in {
    val record = withDisplay("creationdate", "1975; 1976; 1977")
    assert(extractor.date(record) === Seq("1975-1977").map(stringOnlyTimeSpan))
  }

  it should "map the format" in
    assert(extractor.format(weber).contains("photographs"))

  it should "report the extent statements among the format values as extent" in {
    assert(
      extractor.extent(unlv) === Seq(
        "3249 x 2122 pixels",
        "5.42 x 3.54 inches",
        "20,684,014 bytes"
      )
    )
    assert(extractor.extent(reno) === Seq("4 pages"))
    assert(extractor.extent(suu) === Seq())
  }

  it should "leave extent statements out of the format" in {
    assert(extractor.format(unlv) === Seq("postcards"))
    assert(extractor.format(reno) === Seq("Personal correspondence"))
  }

  it should "not construct a IIIF manifest the record does not give" in
    assert(extractor.iiifManifest(byu) === Seq())


  it should "map identifiers out of Primo's labelled form" in
    assert(
      extractor.identifier(suu) === Seq(
        "Building the Emery Canal",
        "http://contentdm.li.suu.edu/cdm/ref/collection/Emery/id/661",
        "oai:contentdm.li.suu.edu:Emery/661"
      )
    )

  it should "keep the three-letter code when a value names a language several ways" in {
    assert(extractor.language(byu) === Seq("eng").map(nameOnlyConcept))
    assert(extractor.language(weber) === Seq("eng").map(nameOnlyConcept))
  }

  it should "keep every language when one value names several" in {
    def languages(value: String) =
      extractor.language(withDisplay("language", value))
    assert(languages("fre;eng") === Seq("fre", "eng").map(nameOnlyConcept))
    assert(
      languages("German; ger; ge; Syriac; syr; sy;") ===
        Seq("ger", "syr").map(nameOnlyConcept)
    )
    assert(
      languages("English; American Sign Language") ===
        Seq("English", "American Sign Language").map(nameOnlyConcept)
    )
  }

  it should "keep a language that no code beside it repeats" in {
    def languages(value: String) =
      extractor.language(withDisplay("language", value))
    assert(
      languages("eng; American Sign Language") ===
        Seq("eng", "American Sign Language").map(nameOnlyConcept)
    )
    assert(
      languages("English; eng; en; American Sign Language") ===
        Seq("eng", "American Sign Language").map(nameOnlyConcept)
    )
    assert(languages("eng; en; Navajo") === Seq("eng", "Navajo").map(nameOnlyConcept))
    // A name is a repeat by what it says, not by standing before a code.
    assert(
      languages("American Sign Language; eng") ===
        Seq("American Sign Language", "eng").map(nameOnlyConcept)
    )
  }

  it should "report a three-letter name and its code once" in {
    def languages(value: String) =
      extractor.language(withDisplay("language", value))
    assert(languages("Lao; lao; lo") === Seq("lao").map(nameOnlyConcept))
    // With no lower-case twin it is passed on as given.
    assert(languages("Lao") === Seq("Lao").map(nameOnlyConcept))
    assert(languages("Ute; eng") === Seq("Ute", "eng").map(nameOnlyConcept))
  }

  // Both values are from MWDL records harvested in August 2026.
  it should "leave out a code's ISO name when the name itself holds a semicolon" in {
    def languages(value: String) =
      extractor.language(withDisplay("language", value))
    assert(languages("Spanish; Castilian; spa; es") === Seq("spa").map(nameOnlyConcept))
    // "Castillian" is not ISO's spelling, so it is not known to repeat spa
    // and is passed on as given. Kekchi has no code beside it.
    assert(
      languages("Spanish; Castillian; spa; es; Mayan languages; myn; Kekchi") ===
        Seq("Castillian", "spa", "myn", "Kekchi").map(nameOnlyConcept)
    )
  }

  private def places(values: String*) = extractor.place(withDisplay("lds02", values: _*))

  it should "map a place's name, link and coordinates from lds02" in {
    assert(
      places(
        "Ogden, Weber County, Utah, United States, http://sws.geonames.org/11788968, 41.22809, -111.96766"
      ) === Seq(
        DplaPlace(
          name = Some("Ogden, Weber County, Utah, United States"),
          coordinates = Some("41.22809, -111.96766"),
          exactMatch = Seq(URI("http://sws.geonames.org/11788968"))
        )
      )
    )
    // UVU ends the link with a slash and the value with a comma.
    assert(
      places("Utah, United States, https://sws.geonames.org/5549030/, 39.25024, -111.75103,") === Seq(
        DplaPlace(
          name = Some("Utah, United States"),
          coordinates = Some("39.25024, -111.75103"),
          exactMatch = Seq(URI("https://sws.geonames.org/5549030/"))
        )
      )
    )
    // UVU writes some with no-break spaces.
    assert(
      places(
        "Mapleton,\u00a0Utah\u00a0County, http://sws.geonames.org/5777915/mapleton,\u00a040.13023,\u00a0-111.57853"
      ) === Seq(
        DplaPlace(
          name = Some("Mapleton, Utah County"),
          coordinates = Some("40.13023, -111.57853"),
          exactMatch = Seq(URI("http://sws.geonames.org/5777915/mapleton"))
        )
      )
    )
    // Utah gives a link with no comma before it and no coordinates.
    assert(
      places(
        "Farmington, Davis, Utah, United States https://www.geonames.org/5774662/farmington.html"
      ) === Seq(
        DplaPlace(
          name = Some("Farmington, Davis, Utah, United States"),
          exactMatch = Seq(URI("https://www.geonames.org/5774662/farmington.html"))
        )
      )
    )
  }

  it should "map a place with no link by its name, as given" in {
    assert(places("Las Vegas", "Sparks (Nev.)") === Seq("Las Vegas", "Sparks (Nev.)").map(nameOnlyPlace))
    assert(places("121 Vesta St., Reno, NV") === Seq(nameOnlyPlace("121 Vesta St., Reno, NV")))
    assert(places("Las Vegas", " Las Vegas ", "") === Seq(nameOnlyPlace("Las Vegas")))
  }

  it should "split the places of one lds02 value" in {
    assert(
      places("Brigham City (Utah); Tremonton (Utah)", "Nauvoo (Ill.);") ===
        Seq("Brigham City (Utah)", "Tremonton (Utah)", "Nauvoo (Ill.)").map(nameOnlyPlace)
    )
    // With a link each, divided by a semicolon or by nothing but a space.
    val provo = DplaPlace(
      name = Some("Provo, Utah County, Utah, United States"),
      exactMatch = Seq(URI("http://sws.geonames.org/5780026"))
    )
    val lindon = DplaPlace(
      name = Some("Lindon, Utah, Utah, United States"),
      exactMatch = Seq(URI("https://www.geonames.org/5777332/lindon.html"))
    )
    assert(
      places(
        "Provo, Utah County, Utah, United States, http://sws.geonames.org/5780026; Lindon, Utah, Utah, United States https://www.geonames.org/5777332/lindon.html"
      ) === Seq(provo, lindon)
    )
    assert(
      places(
        "Lindon, Utah, Utah, United States https://www.geonames.org/5777332/lindon.html Provo, Utah County, Utah, United States, http://sws.geonames.org/5780026 Ogden"
      ) === Seq(lindon, provo, nameOnlyPlace("Ogden"))
    )
  }

  it should "map coordinates given with no name or link, and a link given with no name" in {
    assert(places("40.76078, -111.89105") === Seq(DplaPlace(coordinates = Some("40.76078, -111.89105"))))
    // Utah also writes the pair with a space or a slash; all are reported alike.
    Seq("40.76078 -111.89105", "40.76078 / -111.89105", "40.76078, -111.89105;").foreach { pair =>
      assert(places(pair) === Seq(DplaPlace(coordinates = Some("40.76078, -111.89105"))), pair)
    }
    // Half a pair is not coordinates.
    assert(places("37.262222", "-110.159639") === Seq("37.262222", "-110.159639").map(nameOnlyPlace))
    // UVU sometimes divides the name from its link with a semicolon.
    assert(
      places(
        "Orem, Utah County, Utah United States; http://sws.geonames.org/5779334/, 40.2969, -111.69465;"
      ) === Seq(
        nameOnlyPlace("Orem, Utah County, Utah United States"),
        DplaPlace(
          coordinates = Some("40.2969, -111.69465"),
          exactMatch = Seq(URI("http://sws.geonames.org/5779334/"))
        )
      )
    )
  }

  it should "keep a DCMI Box as one place" in {
    val box = "northlimit=42.2; eastlimit=-110; southlimit=32.2; westlimit=-126"
    assert(places(box) === Seq(nameOnlyPlace(box)))
  }

  it should "map the periods from lds05" in {
    def periods(values: String*) = extractor.temporal(withDisplay("lds05", values: _*))
    assert(periods("1973") === Seq(stringOnlyTimeSpan("1973")))
    assert(
      periods("1923-1928; 1945-1958", "Brimhall Era 1904-1921;", "2020s (2020 - 2029)") ===
        Seq("1923-1928", "1945-1958", "Brimhall Era 1904-1921", "2020s (2020 - 2029)")
          .map(stringOnlyTimeSpan)
    )
    assert(extractor.place(withDisplay("lds05", "1973")) === Seq())
    assert(extractor.temporal(withDisplay("lds02", "Ogden")) === Seq())
  }

  // Weber State's periods arrive this way (live records, December 2026).
  it should "map a run of consecutive years in lds05 as one period" in {
    def periods(values: String*) = extractor.temporal(withDisplay("lds05", values: _*))
    assert(periods("1877; 1878; 1879; 1880") === Seq(stringOnlyTimeSpan("1877-1880")))
    assert(periods("1877; 1878; 1879;") === Seq(stringOnlyTimeSpan("1877-1879")))
    // Years with a gap, or beside anything else, are periods of their own.
    assert(periods("1877; 1879") === Seq("1877", "1879").map(stringOnlyTimeSpan))
    assert(
      periods("1877; 1878; Brimhall Era 1904-1921") ===
        Seq("1877", "1878", "Brimhall Era 1904-1921").map(stringOnlyTimeSpan)
    )
  }

  // Deliberate: coverage mixes places and periods and does not say which is
  // which, so neither is guessed.
  it should "map neither place nor temporal from coverage" in {
    assert(extractor.place(utah) === Seq())
    assert(extractor.temporal(utah) === Seq())
    val mixed =
      withDisplay("coverage", "1960s (1960 - 1969)", "Las Vegas", "McDonald Era 1945-1949")
    assert(extractor.place(mixed) === Seq())
    assert(extractor.temporal(mixed) === Seq())
  }

  it should "not map the publisher, which is the repository or a credit line" in {
    assert(extractor.publisher(uvu) === Seq())
    assert(extractor.publisher(unlv) === Seq())
  }

  it should "map the type, naming Primo's text_resource as text" in {
    assert(extractor.`type`(uvu) === Seq("text"))
    assert(extractor.`type`(byu) === Seq("image"))
  }

  // UNLV's record is an image/tiff. Its type is not inferred from that.
  it should "pass on a type of other as given" in {
    assert(extractor.`type`(suu) === Seq("other"))
    assert(extractor.`type`(unlv) === Seq("other"))
  }

  it should "report a rights value that is a rights URI as edmRights" in {
    assert(
      extractor.edmRights(utah) ===
        Seq(URI("http://rightsstatements.org/vocab/CNE/1.0/"))
    )
    assert(
      extractor.rights(utah) ===
        Seq("http://rightsstatements.org/vocab/CNE/1.0/")
    )
  }

  // What Classic's lds13 held, and what was published for these records in
  // June 2026: http://rightsstatements.org/vocab/InC-EDU/1.0/ for both.
  it should "read the rights URI out of a rights statement that contains one" in {
    val inCopyrightEdu = Seq(URI("http://rightsstatements.org/vocab/InC-EDU/1.0/"))
    assert(extractor.edmRights(uvu) === inCopyrightEdu)
    assert(extractor.edmRights(weber) === inCopyrightEdu)
  }

  it should "keep the rights statement whole when it contains a rights URI" in
    assert(
      extractor.rights(uvu) === Seq(
        "In Copyright - Educational Use Permitted: http://rightsstatements.org/vocab/InC-EDU/1.0/"
      )
    )

  it should "not take a statement's other links for a rights URI" in {
    // UNLV's statement links to its reproductions page.
    assert(extractor.rights(unlv).head.contains("https://www.library.unlv.edu/"))
    assert(extractor.edmRights(unlv) === Seq())
    assert(extractor.rights(unlv).size === 2)
    assert(extractor.rights(unlv).last === "Copyright Not Evaluated")
  }

  it should "leave the punctuation around a rights URI behind" in {
    def edmRights(statement: String) =
      extractor.edmRights(withDisplay("rights", statement))
    assert(
      edmRights("Free of known restrictions (http://rightsstatements.org/vocab/NoC-US/1.0/).") ===
        Seq(URI("http://rightsstatements.org/vocab/NoC-US/1.0/"))
    )
    assert(
      edmRights("See https://creativecommons.org/licenses/by-nc/4.0/; all other rights reserved") ===
        Seq(URI("https://creativecommons.org/licenses/by-nc/4.0/"))
    )
    assert(edmRights("All rights reserved.") === Seq())
  }

  it should "leave a quotation mark around a rights URI behind" in {
    val inCopyright = Seq(URI("http://rightsstatements.org/vocab/InC/1.0/"))
    Seq(
      "See 'http://rightsstatements.org/vocab/InC/1.0/'.",
      // Escaped twice: once for Scala, once for the JSON the record is built from.
      "See \\\"http://rightsstatements.org/vocab/InC/1.0/\\\".",
      "See \u2018http://rightsstatements.org/vocab/InC/1.0/\u2019.",
      "See \u201Chttp://rightsstatements.org/vocab/InC/1.0/\u201D."
    ).foreach(statement => assert(extractor.edmRights(withDisplay("rights", statement)) === inCopyright))
  }

  it should "read two rights URIs written with a semicolon between them as two" in {
    val record = withDisplay(
      "rights",
      "http://rightsstatements.org/vocab/InC/1.0/;https://creativecommons.org/licenses/by/4.0/"
    )
    assert(
      extractor.edmRights(record) === Seq(
        URI("http://rightsstatements.org/vocab/InC/1.0/"),
        URI("https://creativecommons.org/licenses/by/4.0/")
      )
    )
  }

  it should "give no original id when nothing follows the last colon of the original source id" in {
    // The source code alone would be the same id for every such record.
    Seq("oai:example:", "oai:example: ").foreach { original =>
      val record = Document(
        parse(s"""{"pnx": {"control": {"originalsourceid": ["$original"]}, "display": {"source": ["DIGCOLL_BYU_12"]}}}""")
      )
      assert(extractor.originalId(record) === None)
    }
  }

  it should "report a rights URI once when a record states it twice" in {
    val record = withDisplay(
      "rights",
      "http://rightsstatements.org/vocab/InC/1.0/",
      "In Copyright: http://rightsstatements.org/vocab/InC/1.0/"
    )
    assert(
      extractor.edmRights(record) ===
        Seq(URI("http://rightsstatements.org/vocab/InC/1.0/"))
    )
  }

  it should "map the data provider from MWDL's label for the record's source code" in {
    assert(
      extractor.dataProvider(suu) ===
        Seq(nameOnlyAgent("Southern Utah University Digital Collections"))
    )
    assert(
      extractor.dataProvider(utah) ===
        Seq(nameOnlyAgent("University of Utah J. Willard Marriott Digital Library"))
    )
  }

  it should "map every fixture record without an error" in
    published.foreach { case (name, _, _) =>
      assert(errorFields(record(name)) === Seq(), name)
    }

  // The label is also on each record's own link, after "Display resource from".
  it should "name every record's source as the record's own link does" in
    published.foreach { case (name, _, _) =>
      val linkLabels = (record(name).get \ "delivery" \ "link" \ "displayLabel").children.map(_.values.toString)
      val named = extractor.dataProvider(record(name)).flatMap(_.name)
      assert(named.size === 1, name)
      assert(linkLabels.contains("Display resource from " + named.head), name)
    }

  it should "leave out MWDL's finding-aid sources, and hold one it expects back" in {
    Seq("DIGCOLL_BYU_25", "DIGCOLL_OCA_30", "DIGCOLL_OCA_30_USU", "DIGCOLL_OCA_30_UU").foreach { code =>
      val findingAid = withDisplay("source", code)
      assert(extractor.dataProvider(findingAid) === Seq(), code)
      assert(errorFields(findingAid).contains("dataProvider"), code)
    }
    assert(
      extractor.dataProvider(withDisplay("source", "DIGCOLL_ORE_47")) ===
        Seq(nameOnlyAgent("Oregon Digital"))
    )
  }

  it should "map no data provider for a source code that is not in the table, or a record with none" in {
    val unknown = withDisplay("source", "DIGCOLL_XXX_99")
    assert(extractor.dataProvider(unknown) === Seq())
    assert(extractor.dataProvider(withDisplay("title", "no source")) === Seq())
    assert(errorFields(unknown).contains("dataProvider"))
  }

  it should "tag a Northwest Digital Heritage data provider, and no other" in {
    val oregon = new MwdlMapping {
      override protected def dataProviderLabels: Map[String, String] =
        Map("DIGCOLL_UUU_11" -> "University of Oregon Libraries")
    }
    assert(oregon.tags(utah) === Seq(URI("nwdh")))
    assert(extractor.tags(utah) === Seq())
  }

  it should "link to the record's own page" in {
    assert(
      extractor.isShownAt(suu) === Seq(
        "http://contentdm.li.suu.edu/cdm/ref/collection/Emery/id/661"
      ).map(stringOnlyWebResource)
    )
    // UNLV gives two links to the same item; the first is its own site's.
    assert(
      extractor.isShownAt(unlv) === Seq(
        "https://special.library.unlv.edu/ark%3A/62930/d13775z3x"
      ).map(stringOnlyWebResource)
    )
  }

  it should "link by the service address, not by the record's links" in {
    val moved = Document(parse("""{"delivery": {
      "link": [{"linkType": "addlink", "linkURL": "https://example.org/from-link"}],
      "electronicServices": [{"serviceUrl": "https://example.org/from-service"}]
    }}"""))
    assert(
      extractor.isShownAt(moved) === Seq(stringOnlyWebResource("https://example.org/from-service"))
    )
  }

  it should "use only its own link and thumbnail when Primo has merged duplicates into it" in {
    assert(
      extractor.isShownAt(byuDedup) === Seq(
        "http://contentdm.lib.byu.edu/cdm/ref/collection/BYUICampus/id/2223"
      ).map(stringOnlyWebResource)
    )
    assert(
      extractor.preview(byuDedup) === Seq(
        "https://contentdm.lib.byu.edu/utils/getthumbnail/collection/BYUICampus/id/2223"
      ).map(stringOnlyWebResource)
    )
  }

  it should "map the thumbnail" in
    assert(
      extractor.preview(weber) ===
        Seq("https://digital.weber.edu/thumb?id=143481").map(stringOnlyWebResource)
    )

  it should "not take a site logo for a thumbnail" in
    assert(extractor.preview(reno) === Seq())

  it should "name Mountain West Digital Library as the provider" in
    assert(
      extractor.provider(suu) === EdmAgent(
        name = Some("Mountain West Digital Library"),
        uri = Some(URI("http://dp.la/api/contributor/mwdl"))
      )
    )
}
