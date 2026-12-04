package dpla.ingestion3.utils

import dpla.ingestion3.model.harvestAvroSchema

import java.io.{File, PrintWriter}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions.{col, explode, size, udf}

/** Merges a delta OAI harvest of some sets into the last full harvest.
  *
  * Used by scripts/harvest/tn-delta-ingest.sh. The delta harvest re-harvests
  * only the listed sets. Every other set is carried over from the base harvest
  * unchanged.
  *
  *   - A base record is kept if it belongs to at least one set that was not
  *     re-harvested. A record whose sets were all re-harvested is dropped; if it
  *     is still published, the delta has it.
  *   - A base record with no set at all is kept, and counted in the summary.
  *   - When the same id is in both, the delta copy wins.
  *
  * A record's sets are read from its stored document: the setSpec elements in
  * the OAI header, plus the set attribute of the <request> element that
  * LocalOaiHarvester adds under <about>.
  *
  * Arguments (positional):
  *   1. base harvest (Avro directory)
  *   2. delta harvest (Avro directory)
  *   3. re-harvested sets, comma-separated
  *   4. output path, <root>/<hub>/harvest/<yyyyMMdd_HHmmss>-<hub>-OriginalRecord.avro
  *   5. provider short name (written to _MANIFEST)
  *   6. Spark master
  *   7. optional: --allow-emptied-sets
  *
  * Without --allow-emptied-sets the merge fails, writing nothing, when a set
  * had records in the base but none in the delta: that would drop the whole
  * set, which is more likely a harvest problem than a real change.
  */
object OaiSetDeltaMergeUtil {

  private val SetSpecPattern =
    """<(?:[\w-]+:)?setSpec(?:\s[^>]*)?>\s*([^<]*?)\s*</(?:[\w-]+:)?setSpec>""".r

  private val RequestSetPattern =
    """<(?:[\w-]+:)?request\s[^>]*?\bset="([^"]*)"""".r

  private val OutputNamePattern =
    """^\d{8}_\d{6}-[\w-]+-OriginalRecord\.avro$""".r

  /** Sets a stored harvest document belongs to. */
  def setSpecs(document: String): Seq[String] =
    if (document == null) Seq.empty
    else
      (SetSpecPattern.findAllMatchIn(document).map(m => unescape(m.group(1))) ++
        RequestSetPattern.findAllMatchIn(document).map(m => unescape(m.group(1))))
        .map(_.trim)
        .filter(_.nonEmpty)
        .toSeq
        .distinct

  private def unescape(s: String): String =
    s.replace("&lt;", "<")
      .replace("&gt;", ">")
      .replace("&quot;", "\"")
      .replace("&apos;", "'")
      .replace("&amp;", "&")

  /** Whether a base record survives the merge. */
  def keepFromBase(sets: Seq[String], deltaSets: Set[String]): Boolean =
    sets.isEmpty || sets.exists(s => !deltaSets.contains(s))

  /** Parses the comma-separated set argument. */
  def parseSets(arg: String): Set[String] =
    arg.split(",").map(_.trim).filter(_.nonEmpty).toSet

  /** Listed sets that had base records but no delta records. */
  def emptiedSets(
      deltaSets: Set[String],
      baseCounts: Map[String, Long],
      deltaCounts: Map[String, Long]
  ): Seq[String] =
    deltaSets.toSeq.sorted.filter(s =>
      baseCounts.getOrElse(s, 0L) > 0 && deltaCounts.getOrElse(s, 0L) == 0
    )

  def validOutputName(path: String): Boolean =
    OutputNamePattern.pattern
      .matcher(new File(path.stripSuffix("/")).getName)
      .matches()

  def main(args: Array[String]): Unit = {
    if (args.length < 6 || args.length > 7) {
      System.err.println(
        "Usage: OaiSetDeltaMergeUtil <base> <delta> <sets> <output> <provider> <sparkMaster> [--allow-emptied-sets]"
      )
      System.exit(1)
    }
    val Array(basePath, deltaPath, setsArg, outputPath, provider, sparkMaster) =
      args.take(6)
    val allowEmptied = args.length == 7 && args(6) == "--allow-emptied-sets"
    if (args.length == 7 && !allowEmptied) {
      System.err.println(s"Unknown option: ${args(6)}")
      System.exit(1)
    }
    if (!validOutputName(outputPath)) {
      System.err.println(
        s"Output must be named <yyyyMMdd_HHmmss>-<hub>-OriginalRecord.avro: $outputPath"
      )
      System.exit(1)
    }
    if (new File(outputPath).exists()) {
      System.err.println(s"Output already exists: $outputPath")
      System.exit(1)
    }
    val deltaSets = parseSets(setsArg)
    if (deltaSets.isEmpty) {
      System.err.println("No sets given.")
      System.exit(1)
    }

    println(s"""
        | Running OAI set delta merge
        | - base = $basePath
        | - delta = $deltaPath
        | - sets = ${deltaSets.toSeq.sorted.mkString(", ")}
        | - output = $outputPath
        | - sparkMaster = $sparkMaster
        """.stripMargin)

    val spark = SparkSession
      .builder()
      .config(
        new SparkConf()
          .setAppName("OAI set delta merge")
          .setMaster(sparkMaster)
      )
      .getOrCreate()

    val start = LocalDateTime.now()
    val result = run(spark, basePath, deltaPath, deltaSets, outputPath, provider, allowEmptied, start)
    spark.stop()
    result match {
      case Left(err) =>
        System.err.println(s"MERGE FAILED: $err")
        System.exit(1)
      case Right(summary) =>
        println(summary)
    }
  }

  private def run(
      spark: SparkSession,
      basePath: String,
      deltaPath: String,
      deltaSets: Set[String],
      outputPath: String,
      provider: String,
      allowEmptied: Boolean,
      start: LocalDateTime
  ): Either[String, String] = {
    val columns = Seq("id", "ingestDate", "provider", "document", "mimetype")
    val setsUdf = udf((doc: String) => setSpecs(doc))
    val deltaSetsBc = spark.sparkContext.broadcast(deltaSets)
    // Spark hands array columns to a UDF as a mutable ArraySeq, which isn't an
    // immutable Seq in Scala 2.13: take scala.collection.Seq and convert.
    val keepUdf = udf((sets: scala.collection.Seq[String]) =>
      keepFromBase(sets.toSeq, deltaSetsBc.value)
    )

    def load(path: String): DataFrame =
      spark.read
        .format("avro")
        .load(path)
        .select(columns.map(col): _*)
        .withColumn("sets", setsUdf(col("document")))

    val base = load(basePath)
    val delta = load(deltaPath)

    val baseCount = base.count()
    val baseNoSet = base.filter(size(col("sets")) === 0).count()
    val deltaCount = delta.count()
    val deltaUnique = delta.dropDuplicates("id")
    val deltaUniqueCount = deltaUnique.count()

    def countsBySet(df: DataFrame): Map[String, Long] =
      df.select(explode(col("sets")).as("set"))
        .filter(col("set").isin(deltaSets.toSeq: _*))
        .groupBy("set")
        .count()
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap

    val baseBySet = countsBySet(base)
    val deltaBySet = countsBySet(deltaUnique)

    val emptied = emptiedSets(deltaSets, baseBySet, deltaBySet)
    if (emptied.nonEmpty && !allowEmptied)
      return Left(
        s"These sets had records in the base but none in the delta: ${emptied.mkString(", ")}. " +
          "Check the delta harvest. If the sets really are empty now, rerun with --allow-emptied-sets."
      )

    val keptBase = base.filter(keepUdf(col("sets")))
    val keptBaseCount = keptBase.count()
    val droppedCount = baseCount - keptBaseCount

    val deltaIds = deltaUnique.select("id")
    val replaced = keptBase.join(deltaIds, Seq("id"), "left_semi").count()
    val carried = keptBase.join(deltaIds, Seq("id"), "left_anti")

    val merged = carried.drop("sets").unionByName(deltaUnique.drop("sets"))
    merged.write
      .format("avro")
      .option("avroSchema", harvestAvroSchema.toString)
      .mode(SaveMode.ErrorIfExists)
      .save(outputPath)

    val mergedCount = spark.read.format("avro").load(outputPath).count()
    val expected = keptBaseCount - replaced + deltaUniqueCount
    if (mergedCount != expected) {
      // Without _SUCCESS nothing downstream treats the output as complete.
      new File(s"$outputPath/_SUCCESS").delete()
      return Left(
        s"Merged count $mergedCount does not match expected $expected. Output left at $outputPath for inspection; do not use it."
      )
    }

    val fmt = (n: Long) => f"$n%,d"
    val perSet = deltaSets.toSeq.sorted
      .map { s =>
        val b = baseBySet.getOrElse(s, 0L)
        val d = deltaBySet.getOrElse(s, 0L)
        val note =
          if (b == 0 && d == 0) "  (no records in base or delta)"
          else if (b == 0) "  (new set)"
          else if (d == 0) "  (EMPTIED)"
          else ""
        f"  $s%-30s base ${fmt(b)}%10s  delta ${fmt(d)}%10s$note"
      }
      .mkString("\n")

    val summary =
      s"""OAI set delta merge
         |Base:   $basePath
         |Delta:  $deltaPath
         |Output: $outputPath
         |
         |Base records:                 ${fmt(baseCount)}
         |  with no set (kept):         ${fmt(baseNoSet)}
         |  only in re-harvested sets:  ${fmt(droppedCount)} (dropped)
         |  kept:                       ${fmt(keptBaseCount)}
         |  replaced by delta copy:     ${fmt(replaced)}
         |Delta records:                ${fmt(deltaCount)} (${fmt(deltaUniqueCount)} unique)
         |Merged records:               ${fmt(mergedCount)}
         |
         |Re-harvested sets:
         |$perSet
         |""".stripMargin

    val manifest = Seq(
      "Activity: Harvest",
      s"Provider: $provider",
      s"Record count: $mergedCount",
      "Delta merge: true",
      s"Base: $basePath",
      s"Delta: $deltaPath",
      s"Re-harvested sets: ${deltaSets.toSeq.sorted.mkString(",")}",
      s"Start date/time: ${start.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))}"
    ).mkString("\n")

    write(s"$outputPath/_SUMMARY", summary)
    write(s"$outputPath/_MANIFEST", manifest)
    Right(summary)
  }

  private def write(path: String, text: String): Unit = {
    val w = new PrintWriter(new File(path), "UTF-8")
    try w.write(text + "\n")
    finally w.close()
  }
}
