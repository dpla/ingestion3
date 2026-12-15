package dpla.ingestion3.harvesters

import dpla.ingestion3.utils.Utils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import scala.io.Source
import scala.util.Try

/** How a harvest's record count compares with the total its hub publishes,
  * as recorded in the harvest's `_MANIFEST` and reported to the hub.
  *
  * Only a harvester that can ask its hub for a total has one: at present the
  * Primo harvester. The manifest lines are plain `Key: value`, with whole
  * numbers unformatted, so a script can read them as it reads `Record count`.
  */
object HarvestTally {

  /** What the hub says it publishes. Absent when it could not be read. */
  val Published = "Published total"

  /** How many of those the harvest holds, counted as the hub counts them. */
  val Harvested = "Harvested of published"

  /** Published less harvested, never below zero; or [[NotVerified]]. */
  val Gap = "Tally gap"

  /** The gap as a percentage of the published total, to three places. */
  val GapPercent = "Tally gap percent"

  /** Records written beyond those the hub's total counts: ones the hub merges
    * with another record and does not list.
    */
  val Merged = "Merged records"

  val NotVerified = "not verified"

  /** The manifest lines for one harvest.
    *
    * @param published the hub's total, if it was read
    * @param harvested records held, counted as the hub's total counts them
    * @param written   records written to the harvest
    */
  def notes(published: Option[Long], harvested: Long, written: Long): Map[String, String] = {
    val held = Map(Harvested -> harvested.toString, Merged -> math.max(0L, written - harvested).toString)
    published.filter(_ > 0) match {
      case Some(total) =>
        val gap = math.max(0L, total - harvested)
        held ++ Map(
          Published -> total.toString,
          Gap -> gap.toString,
          GapPercent -> f"${gap * 100.0 / total}%.3f"
        )
      case None => held + (Gap -> NotVerified)
    }
  }

  private val keys = Set(Published, Harvested, Gap, GapPercent, Merged)

  /** The tally lines of the manifest in a harvest directory, local or in S3,
    * for the mapping that reads the harvest to copy into its own manifest.
    * The hub's summary is written from the mapping, sometimes long after the
    * harvest has been pruned from the machine, so the tally travels with it.
    * Empty when the harvest has no manifest or took no tally.
    */
  def carriedFrom(harvestDir: String, hadoop: Configuration): Map[String, String] =
    Try {
      val path = new Path(harvestDir, "_MANIFEST")
      val source = Source.fromInputStream(path.getFileSystem(hadoop).open(path), "UTF-8")
      try parse(source.getLines().toList).filter { case (key, _) => keys(key) }
      finally source.close()
    }.getOrElse(Map.empty)

  /** The `Key: value` lines of a manifest, as a map. */
  def parse(manifest: Iterable[String]): Map[String, String] =
    manifest.flatMap { line =>
      line.split(":", 2) match {
        case Array(key, value) => Some(key.trim -> value.trim)
        case _                 => None
      }
    }.toMap

  /** A plain-text section for the hub's ingest summary, or none when the
    * manifest holds no tally: a hub whose harvester does not take one.
    */
  def report(manifest: Map[String, String]): Option[String] = {
    def number(key: String): Option[Long] = manifest.get(key).flatMap(_.toLongOption)
    val merged = number(Merged).filter(_ > 0).map { n =>
      s"\nRecords your catalog merges with another one and does not list are harvested as well: ${Utils.formatNumber(n)} in this harvest. They are not part of the figures above."
    }.getOrElse("")
    val heading = "\nHarvest Completeness\n--------------------\n"
    (number(Published), number(Harvested), number(Gap)) match {
      case (Some(total), Some(harvested), Some(gap)) =>
        val percent = manifest.get(GapPercent).map(p => s" ($p%)").getOrElse("")
        Some(
          heading +
            s"Records your catalog publishes to DPLA:  ${Utils.formatNumber(total)}\n" +
            s"Of those, harvested:                     ${Utils.formatNumber(harvested)}\n" +
            s"Not harvested:                           ${Utils.formatNumber(gap)}$percent\n" +
            merged
        )
      case _ if manifest.get(Gap).contains(NotVerified) =>
        Some(
          heading +
            "The total your catalog publishes to DPLA could not be read when this harvest finished,\n" +
            "so the number of records harvested was not compared with it.\n" +
            merged
        )
      case _ => None
    }
  }
}
