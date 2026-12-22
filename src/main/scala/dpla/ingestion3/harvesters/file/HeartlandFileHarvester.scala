package dpla.ingestion3.harvesters.file

import dpla.ingestion3.confs.i3Conf
import dpla.ingestion3.harvesters.file.FileFilters.zipFilter
import dpla.ingestion3.harvesters.{FileResult, LocalHarvester, ParsedResult}
import dpla.ingestion3.mappers.utils.JsonExtractor
import dpla.ingestion3.model.AVRO_MIME_JSON
import org.apache.avro.generic.GenericData
import org.apache.commons.io.IOUtils
import org.apache.logging.log4j.LogManager
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s.jackson.JsonMethods._
import org.json4s.{JValue, _}

import java.io.File
import java.util.zip.ZipInputStream
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

/** Entry for performing a Heartland (Missouri + Iowa) file harvest
  */
class HeartlandFileHarvester(
    spark: SparkSession,
    shortName: String,
    conf: i3Conf
) extends LocalHarvester(shortName, conf)
    with JsonExtractor {

  def mimeType: GenericData.EnumSymbol = AVRO_MIME_JSON

  /** Parses JValue to extract item local item id and renders compact full
    * record
    *
    * @param json
    *   Full JSON item record
    * @return
    *   Option[ParsedResult]
    */
  def getJsonResult(json: JValue): Option[ParsedResult] =
    Option(
      ParsedResult(
        extractString(json \ "@id")
          .getOrElse(throw new RuntimeException("Missing ID")),
        compact(render(json))
      )
    )

  /** Writes out the records of one entry extracted from a zip.
    *
    * @param zipResult
    *   Case class representing extracted items from the zip
    * @return
    *   Count of metadata items found.
    */
  def handleFile(zipResult: FileResult, unixEpoch: Long): Try[Int] =
    zipResult.data match {
      case None =>
        Success(0) // a directory, no results
      case Some(data) =>
        handleSource(Source.fromBytes(data), unixEpoch)
    }

  /** Writes out the records of a source, one line at a time, and closes it.
    * Each line is assumed to hold a single record.
    *
    * @return
    *   Count of metadata items found.
    */
  private def handleSource(lines: => Source, unixEpoch: Long): Try[Int] =
    Using(lines) { source =>
      var itemCount: Int = 0
      for (line <- source.getLines()) {
        val count = Try {

          // Clean up leading/trailing characters
          val json: JValue = parse(line.stripPrefix("[").stripPrefix(","))

          getJsonResult(json) match {
            case Some(item) =>
              writeOut(unixEpoch, item)
              1
            case _ => 0
          }
        } match {
          case Success(num) => num
          case _            => 0
        }

        itemCount += count
      }

      itemCount
    }

  /** Writes out the records of every JSONL and ZIP file in a folder, and
    * closes the output.
    */
  private[file] def writeRecords(inFiles: File, unixEpoch: Long): Unit = {
    // Handle raw JSONL files. These are streamed: a delivery is a single file
    // that has outgrown the 2 GB an array can hold. A read that fails partway
    // stops the harvest, since the records before it are already written out.
    Option(inFiles.listFiles(FileFilters.jsonlFilter))
      .getOrElse(Array.empty[File])
      .foreach { inFile =>
        handleSource(Source.fromFile(inFile), unixEpoch).failed.foreach { e =>
          throw new RuntimeException(s"Couldn't read all of $inFile", e)
        }
      }

    // Handle ZIP files
    Option(inFiles.listFiles(zipFilter))
      .getOrElse(Array.empty[File])
      .foreach(inFile => {
        val inputStream: ZipInputStream = LocalHarvester
          .getZipInputStream(inFile)
          .getOrElse(
            throw new IllegalArgumentException("Couldn't load ZIP files.")
          )
        LocalHarvester
          .iter(inputStream)
          .foreach(result =>
            handleFile(result, unixEpoch) match {
              case Failure(exception) =>
                LogManager
                  .getLogger(this.getClass)
                  .error(s"Caught exception on $inFile.", exception)
              case _ => // do nothing
            }
          )
        IOUtils.closeQuietly(inputStream)
      })

    close()
  }

  /** Executes the Heartland (Missouri + Iowa) harvest
    */
  override def harvest: DataFrame = {
    val harvestTime = System.currentTimeMillis()
    val unixEpoch = harvestTime / 1000L
    val endpoint = conf.harvest.endpoint.getOrElse("in")
    // A delivery can be a dated folder (sync) or a single dated file (cp).
    val inFiles = LocalHarvester.resolveToLocalDir(
      endpoint,
      harvestTime,
      shortName,
      None,
      LocalHarvester.s3SubCmdFor(endpoint)
    )

    writeRecords(inFiles, unixEpoch)

    // Read harvested data into Spark DataFrame.
    val df = spark.read.format("avro").load(tmpOutStr)

    // Filter out records with "status":"deleted"
    df.where(!col("document").like("%\"status\":\"deleted\"%"))
  }
}
