error id: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala:Text#
file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
empty definition using pc, found symbol in pc: 
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -org/apache/hadoop/io/Text#
	 -Text#
	 -scala/Predef.Text#
offset: 2857
uri: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
text:
```scala
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat
import scala.collection.mutable
import java.lang.Iterable

class SKUMapper extends Mapper[LongWritable, Text, Text, Text] {
    val outputKey = new Text()
    val outputValue = new Text()

    override def map(
        key: LongWritable,
        value: Text,
        context: Mapper[LongWritable, Text, Text, Text]#Context
    ): Unit = {
        val line = value.toString()
        
        // Fix: Regex này giúp split dấu phẩy nhưng bỏ qua dấu phẩy nằm TRONG ngoặc kép
        val parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)")

        if (parts.length > 17 && !line.startsWith("index") && !line.startsWith("Order")) {
            try {
                // Xóa bỏ dấu ngoặc kép thừa nếu có ở các trường dữ liệu
                val state = parts(17).replace("\"", "").trim
                val dateStr = parts(2).replace("\"", "").trim
                val month = if (dateStr.contains("-")) dateStr.split("-")(0) else "Unknown"
                val style = parts(7).replace("\"", "").trim
                val sku = parts(8).replace("\"", "").trim
                val size = parts(10).replace("\"", "").trim

                val LowerSize = Set("XS", "S", "M", "L", "XL")

                if (!LowerSize.contains(size)) {
                    outputKey.set(state + "|" + month + "|" + style)
                    outputValue.set(sku)
                    context.write(outputKey, outputValue)
                }
            } catch {
                case _: Exception => 
            }
        }
    }
}

class VarietyReducer extends Reducer[Text, Text, Text, Text] {
    val outputKey = new Text()
    val outputValue = new Text()

    override def reduce(
        key: Text,
        values: Iterable[Text],
        context: Reducer[Text, Text, Text, Text]#Context
    ): Unit = {
        val skuSet = mutable.Set[String]()
        val iter = values.iterator()
        while (iter.hasNext) {
            skuSet += iter.next().toString
        }
        val variety = skuSet.size
        
        val parts = key.toString.split("\\|")
        if (parts.length >= 2) {
            val state = parts(0)
            val month = parts(1)

            // Output key giờ là "State,Month"
            outputKey.set(state + "," + month)
            outputValue.set(variety.toString)
            println("out")
            context.write(outputKey, outputValue)
        }
    }
}

class MedianMapper extends Mapper[LongWritable,Text,Text,Text]{

  val outKey = new Text()
  val outValue = new Text()

  override def map(
    key:LongWritable,
    value:Te@@xt,
    context:Mapper[LongWritable,Text,Text,Text]#Context
  ):Unit={

    val parts = value.toString.split(",")

    val state = parts(0)
    val month = parts(1)
    val variety = parts(3)

    outKey.set(state + "|" + month)
    outValue.set(variety)

    context.write(outKey,outValue)
  }
}

object CountSKU {
    def main(args: Array[String]): Unit = {
        if (args.length != 2) {
            System.err.println("Usage: CountSKU <input> <output>")
            System.exit(1)
        }
        val conf = new Configuration()
        
        // THAY ĐỔI QUAN TRỌNG: Thiết lập dấu phân cách output là dấu phẩy
        conf.set("mapreduce.output.textoutputformat.separator", ",")

        val job = Job.getInstance(conf, "Variety Count CSV")
        job.setJarByClass(this.getClass)
        job.setMapperClass(classOf[SKUMapper])
        job.setReducerClass(classOf[VarietyReducer])
        job.setOutputKeyClass(classOf[Text])
        job.setOutputValueClass(classOf[Text])
        
        FileInputFormat.addInputPath(job, new Path(args(0)))
        FileOutputFormat.setOutputPath(job, new Path(args(1)))
        
        System.exit(if (job.waitForCompletion(true)) 0 else 1)
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 