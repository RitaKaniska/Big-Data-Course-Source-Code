import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat
import scala.collection.mutable
import java.lang.Iterable

class SKUMapper extends Mapper[LongWritable, Text, Text, Text] {

    val outKey = new Text()
    val outValue = new Text()

    override def map(key: LongWritable, value: Text,
                     context: Mapper[LongWritable, Text, Text, Text]#Context): Unit = {

        val line = value.toString
        val parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)")

        if (parts.length > 17 && !line.startsWith("index") && !line.startsWith("Order")) {
            try {
                val state = parts(17).replace("\"", "").trim.toUpperCase
                val dateStr = parts(2).replace("\"", "").trim
                val month = if (dateStr.contains("-")) dateStr.split("-")(0) else "Unknown"

                val style = parts(7).replace("\"", "").trim
                val sku = parts(8).replace("\"", "").trim
                val size = parts(10).replace("\"", "").trim.toUpperCase

                if (state.nonEmpty && style.nonEmpty && sku.nonEmpty && size.nonEmpty) {
                    outKey.set(state + "|" + month + "|" + style + "|" + sku)
                    outValue.set(size)
                    context.write(outKey, outValue)
                }

            } catch { case _: Exception => }
        }
    }
}

class VarietyReducer extends Reducer[Text, Text, Text, Text] {

    val outKey = new Text()
    val outValue = new Text()

    def isLessThanXXL(size: String): Boolean = {
        val s = size.trim.toUpperCase
        !(s == "XXL" || s.matches("[3-9]XL") || s.matches("\\d{2,}XL"))
    }

    override def reduce(key: Text, values: Iterable[Text],
                        context: Reducer[Text, Text, Text, Text]#Context): Unit = {

        var invalid = false

        val iter = values.iterator()
        while (iter.hasNext) {
            val size = iter.next().toString
            if (isLessThanXXL(size)) invalid = true
        }

        if (!invalid) {

            val parts = key.toString.split("\\|")

            if (parts.length >= 4) {

                val state = parts(0)
                val month = parts(1)

                outKey.set(state + "," + month)
                outValue.set("1")

                context.write(outKey, outValue)
            }
        }
    }
}

class MedianMapper extends Mapper[LongWritable, Text, Text, Text] {
    val outKey   = new Text()
    val outValue = new Text()

    override def map(key: LongWritable, value: Text,
                     context: Mapper[LongWritable, Text, Text, Text]#Context): Unit = {
        val line  = value.toString
        val parts = line.split(",")
        if (parts.length >= 3) {
            outKey.set(parts(0) + "," + parts(1))
            outValue.set(parts(2).trim)
            context.write(outKey, outValue)
        }
    }
}

class MedianReducer extends Reducer[Text, Text, Text, Text] {
    val outValue = new Text()

    override def reduce(key: Text, values: Iterable[Text],
                        context: Reducer[Text, Text, Text, Text]#Context): Unit = {
        val list = mutable.ArrayBuffer[Double]()
        val iter = values.iterator()

        while (iter.hasNext) {
            val v = iter.next().toString.trim
            try { if (v.nonEmpty) list += v.toDouble }
            catch { case _: NumberFormatException => }
        }

        if (list.nonEmpty) {
            val sorted = list.sorted
            val n      = sorted.length
            val median = if (n % 2 == 1) sorted(n / 2)
                         else (sorted(n / 2 - 1) + sorted(n / 2)) / 2.0
            outValue.set(median.toString)
            context.write(key, outValue)
        }
    }
}

object CountSKU {
    def main(args: Array[String]): Unit = {
        if (args.length != 2) {
            System.err.println("Usage: CountSKU <input> <output>")
            System.exit(1)
        }

        val conf = new Configuration()
        conf.set("mapreduce.output.textoutputformat.separator", ",")

        val fs        = FileSystem.get(conf)
        val tempPath  = new Path("temp_variety_out")
        val finalPath = new Path(args(1))

        if (fs.exists(tempPath))  fs.delete(tempPath, true)
        if (fs.exists(finalPath)) fs.delete(finalPath, true)

        val job1 = Job.getInstance(conf, "Job 1: Variety Count")
        job1.setJarByClass(this.getClass)
        job1.setMapperClass(classOf[SKUMapper])
        job1.setReducerClass(classOf[VarietyReducer])
        job1.setOutputKeyClass(classOf[Text])
        job1.setOutputValueClass(classOf[Text])
        FileInputFormat.addInputPath(job1, new Path(args(0)))
        FileOutputFormat.setOutputPath(job1, tempPath)

        if (job1.waitForCompletion(true)) {

            val job2 = Job.getInstance(conf, "Job 2: Median Calculation")
            job2.setJarByClass(this.getClass)
            job2.setMapperClass(classOf[MedianMapper])
            job2.setReducerClass(classOf[MedianReducer])
            job2.setOutputKeyClass(classOf[Text])
            job2.setOutputValueClass(classOf[Text])
            FileInputFormat.addInputPath(job2, tempPath)
            FileOutputFormat.setOutputPath(job2, finalPath)

            val success = job2.waitForCompletion(true)

            if (success) {
                fs.delete(tempPath, true)

                val localOut = new java.io.File("problem2_output.csv")
                val writer   = new java.io.PrintWriter(localOut)
                writer.println("state,month,median_variety")

                fs.listStatus(finalPath).foreach { status =>
                    val path = status.getPath
                    if (path.getName.startsWith("part-")) {
                        val br = new java.io.BufferedReader(
                                     new java.io.InputStreamReader(fs.open(path)))
                        var line = br.readLine()
                        while (line != null) {
                            if (line.trim.nonEmpty) writer.println(line.trim)
                            line = br.readLine()
                        }
                        br.close()
                    }
                }
                writer.close()
                println(s"Output written to: ${localOut.getAbsolutePath}")
            }

            System.exit(if (success) 0 else 1)
        }
    }
}