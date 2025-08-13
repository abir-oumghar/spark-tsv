package com.example;

import java.io.IOException;
import java.net.URI;
import java.nio.file.*;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.spark.sql.*;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;

import static org.apache.spark.sql.functions.*;

public class App {
  public static void main(String[] args) throws Exception {
    String input   = (args.length > 0) ? args[0] : "data/in/csv/*.csv";
    String outBase = (args.length > 1) ? args[1] : "data/out";
    String sepArg  = (args.length > 2) ? args[2] : null;      // "," ou "\t"
    String format  = (args.length > 3) ? args[3] : "csv";     // "csv" ou "parquet"
    boolean singleFile = (args.length > 4) && args[4].equalsIgnoreCase("single");

    // Déduire le séparateur si non fourni
    String sep = (sepArg != null) ? sepArg : (input.toLowerCase().contains(".tsv") ? "\t" : ",");

    // Déduire l'extension cible en fonction du séparateur (tu peux forcer avec 'format')
    String ext = "parquet".equalsIgnoreCase(format) ? ".parquet"
              : ( "\t".equals(sep) || input.toLowerCase().contains(".tsv") ? ".tsv" : ".csv");

    SparkSession spark = SparkSession.builder()
        .appName("Batch CSV/TSV -> same filename")
        .master("local[*]")
        .getOrCreate();

    try {
      Dataset<Row> df = spark.read()
          .option("sep", sep)
          .option("header", "true")
          .option("inferSchema", "true")
          .option("quote", "\"")
          .option("escape", "\"")
          .option("multiLine", "true")
          .csv(input);

      // trim toutes les colonnes string
      for (StructField f : df.schema().fields()) {
        if (f.dataType().sameType(DataTypes.StringType)) {
          df = df.withColumn(f.name(), trim(col(f.name())));
        }
      }

      // Ajoute le nom du fichier source
      Dataset<Row> withSrc = df.withColumn("_src", input_file_name());
      List<String> srcs = withSrc.select("_src").distinct().as(Encoders.STRING()).collectAsList();

      Files.createDirectories(Paths.get(outBase));

      for (String src : srcs) {
        String base = baseName(src);                       // ex: imdb_top_1000
        Path tmpDir = Paths.get(outBase, "_tmp_" + UUID.randomUUID());
        String tmp = tmpDir.toString();

        Dataset<Row> sub = withSrc.filter(col("_src").equalTo(lit(src))).drop("_src");
        if ("parquet".equalsIgnoreCase(format)) {
          (singleFile ? sub.coalesce(1) : sub).write().mode("overwrite").parquet(tmp);
        } else {
          (singleFile ? sub.coalesce(1) : sub).write().mode("overwrite")
              .option("header","true").option("sep", sep).csv(tmp);
        }

        Path target = Paths.get(outBase, base + ext);
        moveSinglePart(tmpDir, target);                    // renomme part-* -> <base>.ext
      }

      System.out.println("✅ Terminé. Fichiers dans: " + outBase);
    } finally {
      spark.stop();
    }
  }

  // extrait le nom de fichier sans extension depuis une URI file:/... ou un chemin
  private static String baseName(String uriOrPath) {
    try {
      Path p = Paths.get(URI.create(uriOrPath));
      String name = p.getFileName().toString();
      int dot = name.lastIndexOf('.');
      return (dot > 0) ? name.substring(0, dot) : name;
    } catch (IllegalArgumentException e) {
      String name = new java.io.File(uriOrPath).getName();
      int dot = name.lastIndexOf('.');
      return (dot > 0) ? name.substring(0, dot) : name;
    }
  }

  // déplace le part-* unique vers le fichier cible, puis nettoie le dossier temporaire
  private static void moveSinglePart(Path tmpDir, Path targetFile) throws IOException {
    Files.createDirectories(targetFile.getParent());
    try (Stream<Path> s = Files.list(tmpDir)) {
      Path part = s.filter(p -> p.getFileName().toString().startsWith("part-"))
                   .findFirst()
                   .orElseThrow(() -> new IOException("part-* introuvable dans " + tmpDir));
      Files.move(part, targetFile, StandardCopyOption.REPLACE_EXISTING);
    }
    // supprime le dossier tmp (incluant _SUCCESS, .crc, etc.)
    try (Stream<Path> walk = Files.walk(tmpDir)) {
      walk.sorted((a,b) -> b.getNameCount() - a.getNameCount()).forEach(p -> {
        try { Files.deleteIfExists(p); } catch (IOException ignored) {}
      });
    }
  }
}
