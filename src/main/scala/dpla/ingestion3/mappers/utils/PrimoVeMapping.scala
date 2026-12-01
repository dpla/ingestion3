package dpla.ingestion3.mappers.utils

import dpla.ingestion3.enrichments.normalizations.StringNormalizationUtils._
import dpla.ingestion3.model.EdmTimeSpan
import dpla.ingestion3.model.stringOnlyTimeSpan

/** What the Primo VE hubs' mappings have in common: how the PNX record encodes
  * identifiers, expanded date ranges and resource types.
  */
trait PrimoVeMapping {

  private val identifierLabel = "\\$\\$C[^$]+\\$\\$V".r
  private val year = "[0-9]{4}".r

  /** Splits `pnx.display.identifier` values of the form
    * `$$Cdcidentifier$$V<value>;$$Cdcidentifier$$V<value>` into their values.
    */
  def pnxIdentifiers(values: Seq[String]): Seq[String] =
    values
      .flatMap(_.splitAtDelimiter(";"))
      .map(identifierLabel.replaceAllIn(_, "").trim)
      .filter(_.nonEmpty)

  /** Collapses a semicolon-delimited run of consecutive years (Primo sometimes
    * expands a date range into every year in it) into one "begin-end" string.
    * Anything else is returned as given.
    */
  def collapseYearRange(raw: String): EdmTimeSpan = {
    val parts = raw.splitAtDelimiter(";")
    val years = parts.collect { case p if year.matches(p) => p.toInt }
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

  /** Primo's own resource-type codes, in the words the type enrichment knows.
    * These are the platform's codes for the record, not a partner's statement,
    * so naming them is not a reinterpretation. Unknown codes pass through.
    */
  def primoResourceType(code: String): String = code match {
    case "text_resource"         => "text"
    case "score"                 => "notated music"
    case "newspaper"             => "periodical"
    case "database"              => "dataset"
    case "dissertation"          => "text"
    case "conference_proceeding" => "text"
    case "reference_entry"       => "text"
    case other                   => other
  }
}
