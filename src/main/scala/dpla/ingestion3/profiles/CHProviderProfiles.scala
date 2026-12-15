package dpla.ingestion3.profiles

import dpla.ingestion3.harvesters.Harvester
import dpla.ingestion3.harvesters.api._
import dpla.ingestion3.harvesters.file._
import dpla.ingestion3.harvesters.oai.{IthakaOaiHarvester, LocalOaiHarvester}
import dpla.ingestion3.mappers.providers._
import dpla.ingestion3.mappers.providers.DartmouthMapping

class IthakaProfile extends XmlProfile {
  type Mapping = IthakaMapping

  // JSTOR/Ithaka uses a two-step OAI harvest (OAI + Medias resolution); the harvest
  // type "ithaka.oai" selects IthakaOaiHarvester in HarvestExecutor.buildHarvester.
  override def getHarvester: Class[_ <: Harvester] = classOf[IthakaOaiHarvester]
  override def getMapping = new IthakaMapping
}

/** Biodiversity Heritage Library
  */
class BhlProfile extends XmlProfile {
  type Mapping = BhlMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new BhlMapping
}

/** Connecticut Digital Library Currently down. They're migrating to a new
  * repository.
  */
class CtProfile extends XmlProfile {
  type Mapping = CtMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[VaFileHarvester] // CT reuses the VA zipped XML file harvester
  override def getMapping = new CtMapping
}

/** Community Webs
  */
class CommunityWebsProfile extends JsonProfile {
  type Mapping = CommunityWebsMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[CommunityWebsHarvester]
  override def getMapping = new CommunityWebsMapping
}

/** District Digital Server not around at the moment...
  */
class DcProfile extends XmlProfile {
  type Mapping = DcMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new DcMapping
}

/** Sunshine State Digital Network
  */
class FlProfile extends JsonProfile {
  type Mapping = FlMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[FlFileHarvester]
  override def getMapping = new FlMapping
}

/** J. Paul Getty Trust.
  *
  * Harvested by [[dpla.ingestion3.harvesters.api.PrimoRefreshHarvester]]. Its
  * set cannot be sliced, so every known record id is looked up, one at a time.
  * Paging by offset cannot work here:
  * one query reaches at most ~2,999 of Getty's ~101,400 records, and Ex Libris
  * has said that cap will not be lifted.
  */
class GettyProfile extends JsonProfile {
  type Mapping = GettyMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[PrimoRefreshHarvester]
  override def getMapping = new GettyMapping
}

/** United States Government Publishing Office (GPO)
  */
class GpoProfile extends XmlProfile {
  type Mapping = GpoMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new GpoMapping
}

/** Digital Library of Georgia
  */
class DlgProfile extends JsonProfile {
  type Mapping = DlgMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[DlgFileHarvester]
  override def getMapping = new DlgMapping
}

/** Harvard Library
  */
class HarvardProfile extends XmlProfile {
  type Mapping = HarvardMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new HarvardMapping
}

/** HathiTrust Currently needs rebuilding around their export formats.
  */
class HathiProfile extends XmlProfile {
  type Mapping = HathiMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[HathiFileHarvester]
  override def getMapping = new HathiMapping
}

/** Illinois Digital Heritage Hub
  */
class IlProfile extends XmlProfile {
  type Mapping = IllinoisMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new IllinoisMapping
}

/** Indiana Memory
  */
class InProfile extends XmlProfile {
  type Mapping = InMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new InMapping
}

/** Jewish Heritage and History Hub
  */
class Jh3Profile extends XmlProfile {
  override def getHarvester: Class[_ <: Harvester] = classOf[OaiXmllHarvester]
  override def getMapping = new Jh3Mapping
}

/** Internet Archive
  */
class IaProfile extends JsonProfile {
  type Mapping = IaMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[IaHarvester]
  override def getMapping = new IaMapping
}

/** Kentucky
  * Dead hub. Profile based on migration from ingestion1; kept so the legacy
  * harvest can be re-mapped (#829).
  */
class KyProfile extends JsonProfile {
  type Mapping = KentuckyRetconMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[DplaJsonlFileHarvester]
  override def getMapping = new KentuckyRetconMapping
}

/** Library of Congress
  */
class LocProfile extends JsonProfile {
  type Mapping = LcRetconMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[DplaJsonlFileHarvester]
  override def getMapping = new LcRetconMapping
}

/** Digital Maine
  * Hub has gone out of comms. Profile based on migration from ingestion1;
  * kept so the legacy harvest can be re-mapped (#829).
  */
class MeProfile extends JsonProfile {
  type Mapping = MaineRetconMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[DplaJsonlFileHarvester]
  override def getMapping = new MaineRetconMapping
}

/** Massachusetts - Digital Commonwealth
  */
class MaProfile extends XmlProfile {
  type Mapping = MaMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new MaMapping
}

/** Dartmouth Libraries. MODS harvested from the live OAI-PMH feed (localoai).
  * See docs/ingestion/dartmouth-mapping-draft.md.
  */
class DartmouthProfile extends XmlProfile {
  type Mapping = DartmouthMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new DartmouthMapping
}

/** Digital Maryland
  */
class MarylandProfile extends XmlProfile {
  type Mapping = MarylandMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new MarylandMapping
}

/** Minnesota Digital Library
  */
class MdlProfile extends JsonProfile {
  type Mapping = MdlMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[MdlHarvester]
  override def getMapping = new MdlMapping
}

/** Michigan Service Hub
  */
class MiProfile extends XmlProfile {
  type Mapping = MichiganMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new MichiganMapping
}

/** Mississippi Hub.
  *
  * Harvested by [[dpla.ingestion3.harvesters.api.PrimoRefreshHarvester]].
  * Paging by offset cannot work here: the hub's API key is served on Primo's
  * guest tier, which refuses `offset + limit > 500`.
  */
class MississippiProfile extends JsonProfile {
  type Mapping = MississippiMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[PrimoRefreshHarvester]
  override def getMapping = new MississippiMapping
}

/** Heartland Hub
  */
class HeartlandProfile extends JsonProfile {
  type Mapping = HeartlandMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[HeartlandFileHarvester]
  override def getMapping = new HeartlandMapping
}

/** (Montana) Big Sky Digital Network
  */
class MtProfile extends XmlProfile {
  type Mapping = MtMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new MtMapping
}

/** Mountain West Digital Library.
  *
  * MWDL moved from Primo Classic to Primo VE in August 2026 and is harvested
  * by [[dpla.ingestion3.harvesters.api.PrimoRefreshHarvester]]. `i3.conf` names
  * its view and leaves out its three finding-aid sources
  * (`harvest.discovery.alwaysFacets`), which MWDL does not give DPLA. The hub
  * is on hold there until a first harvest of the new API has been checked.
  *
  * The Primo Classic harvester (in use until August 2026) asked Primo to leave
  * six things out, and the VE harvest has to do the same before MWDL is
  * published again:
  *
  *   - collection-level records (`facet_rtype,exact,collections`)
  *   - University of Utah Theses and Dissertations
  *   - Utah Valley University Student Theses Collection
  *   - Harvard Peabody Site Reports
  *   - Westminster College Institutional Repository
  *   - Salt Lake Community College Digital Archives
  *
  * The five collections were named by `facet_local1` (the last by
  * `facet_local4`). VE's facet names for them are not yet known.
  */
class MwdlProfile extends JsonProfile {
  type Mapping = MwdlMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[PrimoRefreshHarvester]
  override def getMapping = new MwdlMapping
}

/** National Archives and Records Administration
  */
class NaraProfile extends XmlProfile {
  type Mapping = NaraMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[NaraFileHarvester]
  override def getMapping = new NaraMapping
}

/** NJ/DE Digital Collective
  */
class NJDEProfile extends XmlProfile {
  type Mapping = NJDEMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new NJDEMapping
}

/** North Carolina
  */
class NcProfile extends XmlProfile {
  type Mapping = NcMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new NcMapping
}

/** Northwest Digital Heritage
  */
class NorthwestHeritageProfile extends XmlProfile {
  type Mapping = NorthwestHeritageMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[OaiFileHarvester]
  override def getMapping = new NorthwestHeritageMapping
}

/** New York Public Library
  */
class NYPLProfile extends JsonProfile {
  type Mapping = NyplMapping

  override def getHarvester: Class[_ <: Harvester] =
    classOf[NYPLFileHarvester]
  override def getMapping = new NyplMapping
}

/** Ohio Hub
  */
class OhioProfile extends XmlProfile {
  type Mapping = OhioMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[OaiFileHarvester]
  override def getMapping = new OhioMapping
}

/** Oklahoma Hub
  */
class OklahomaProfile extends XmlProfile {
  type Mapping = OklahomaMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new OklahomaMapping
}

/** P2P (Plains2Peaks)
  *   - Colorado and Wyoming
  */
class P2PProfile extends XmlProfile {
  type Mapping = P2PMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new P2PMapping
}

/** Pennsylvania Hub
  */
class PaProfile extends XmlProfile {
  type Mapping = PaMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new PaMapping
}

/** David Rumsey Map Collection
  */
class RumseyProfile extends XmlProfile {
  type Mapping = RumseyMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new RumseyMapping
}

/** South Carolina Digital Library
  */
class ScProfile extends XmlProfile {
  type Mapping = ScMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new ScMapping
}

/** South Dakota
  */
class SdProfile extends JsonProfile {
  type Mapping = SdMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[MdlHarvester]
  override def getMapping = new SdMapping
}

/** Tennessee Digital Library
  */
class TnProfile extends XmlProfile {
  type Mapping = TnMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new TnMapping
}

/** The Portal to Texas History
  */
class TxProfile extends XmlProfile {
  type Mapping = TnMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new TxMapping
}

/** Texas Digital Library (aka Texas 2)
  */
class TxdlProfile extends XmlProfile {
  type Mapping = TxdlMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[OaiFileHarvester]
  override def getMapping = new TxdlMapping
}

/** Smithsonian Institution
  */
class SiProfile extends XmlProfile {
  type Mapping = SiMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[SiFileHarvester]
  override def getMapping = new SiMapping
}

/** Digital Virginias File obtained by going to the GitHub repo and downloading
  * it as a zip
  */
class VirginiasProfile extends XmlProfile {
  type Mapping = VirginiasMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[VaFileHarvester]
  override def getMapping = new VirginiasMapping
}

/** Vermont (Green Mountain Digital Archives)
  */
class VtProfile extends XmlProfile {
  type Mapping = VtMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[VtFileHarvester]
  override def getMapping = new VtMapping
}

/** Recollection Wisconsin
  */
class WiProfile extends XmlProfile {
  type Mapping = WiMapping

  override def getHarvester: Class[_ <: Harvester] = classOf[LocalOaiHarvester]
  override def getMapping = new WiMapping
}
