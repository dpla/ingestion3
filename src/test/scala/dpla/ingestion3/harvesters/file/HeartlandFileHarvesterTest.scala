package dpla.ingestion3.harvesters.file

import dpla.ingestion3.confs.i3Conf
import org.apache.avro.file.DataFileReader
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, FileOutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.jdk.CollectionConverters._

class HeartlandFileHarvesterTest extends AnyFlatSpec with Matchers {

  private val delivery =
    """[{"@id":"a","title":"One"}
      |,{"@id":"b","title":"Dos años"}
      |not json
      |{"title":"no id"}
      |]""".stripMargin

  /** Reads a folder's files and returns the records written, {id: document}. */
  private def harvest(dir: Path): Map[String, String] = {
    // Reading the files doesn't use Spark.
    val harvester = new HeartlandFileHarvester(null, "heartland", i3Conf())
    try {
      harvester.writeRecords(dir.toFile, 0L)
      new File(harvester.tmpOutStr).listFiles().filter(_.getName.endsWith(".avro")).flatMap { f =>
        val reader = new DataFileReader[GenericRecord](f, new GenericDatumReader[GenericRecord]())
        try reader.iterator().asScala.map(r => r.get("id").toString -> r.get("document").toString).toList
        finally reader.close()
      }.toMap
    } finally harvester.cleanUp()
  }

  private val expected =
    Map("a" -> """{"@id":"a","title":"One"}""", "b" -> """{"@id":"b","title":"Dos años"}""")

  "HeartlandFileHarvester" should "harvest one record per line of a JSONL file" in {
    val dir = Files.createTempDirectory("heartland-jsonl")
    Files.write(dir.resolve("mohub_ingest.jsonl"), delivery.getBytes(UTF_8))
    harvest(dir) shouldBe expected
  }

  it should "harvest the same records from a zip" in {
    val dir = Files.createTempDirectory("heartland-zip")
    val zip = new ZipOutputStream(new FileOutputStream(dir.resolve("delivery.zip").toFile))
    zip.putNextEntry(new ZipEntry("mohub_ingest.jsonl"))
    zip.write(delivery.getBytes(UTF_8))
    zip.close()
    harvest(dir) shouldBe expected
  }

  it should "fail rather than keep part of a file it can't finish reading" in {
    val dir = Files.createTempDirectory("heartland-broken")
    val filler = (1 to 5000).map(i => s"""{"@id":"$i"}""").mkString("\n").getBytes(UTF_8)
    Files.write(dir.resolve("mohub_ingest.jsonl"), filler ++ Array(0xc3.toByte, 0x28.toByte))
    val e = intercept[RuntimeException](harvest(dir))
    e.getMessage should include("mohub_ingest.jsonl")
  }
}
