error id: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala:Configuration#
file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
empty definition using pc, found symbol in pc: 
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 2252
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


class SKUMapper extends Mapper[LongWritable,Text,Text,Text]{
    val outputKey = new Text()
    val outputValue = new Text()

    override def map(
        key:LongWritable,
        value: Text,
        context: Mapper[LongWritable, Text, Text, Text]#Context
    ):Unit={
        val line = value.toString()
        val parts = line.split(",")

        val state = parts(17)
        val month = parts(2).toString().split("-")(0)
        val style = parts(7)
        val sku = parts(8)
        val size = parts(10)

        val LowerSize = Set("XS" , "S" , "M" , "L" , "XL")

        println(s"Map Debug: $state -> $month -> $style -> $sku -> $size")
        if(!LowerSize.contains(size))
        {
            outputKey.set(state + "|" + month + "|" + style)
            outputValue.set(sku)
            context.write(outputKey,outputValue)
        }
    }
}

class VarietyReducer extends Reducer[Text, Text, Text, Text]
{
    val outputKey = new Text()
    val outputValue = new Text()

    override def reduce(
        key: Text,
        values: Iterable[Text],
        context Reducer[Text,Text,Text,Text]#Context
    ):Unit={
        val skuSet = mutable.Set[String]()
        val iter = values.iterator()
        while(iter.hasNext())
        {
            skuSet += iter.next().toString
        }
        val variety = skuSet.size
        parts = key.toString.split("\\|")
        val state = parts(0)
        val month = parts(1)

        outputKey.set(state + "|" + month)
        outputValue.set(variety.toString())
        println(s"$state -> $month -> $variety")
        context.write(outputKey,outputValue)
    }
}

object CountSKU
{
    def main(args Array[String]):Unit =>
    {
        if (args.length != 2) 
        {
            System.err.println("Usage: SKUVarietyCount <input path> <output path>")
            System.exit(-1)
        }
        val conf = new Confi@@guration()
            job.setJarByClass(this.getClass)
    job.setMapperClass(classOf[WordMapper])
    job.setReducerClass(classOf[WordReducer])

    job.setOutputKeyClass(classOf[Text])
    job.setOutputValueClass(classOf[IntWritable])

    FileInputFormat.addInputPath(job, new Path(args(0)))
    FileOutputFormat.setOutputPath(job, new Path(args(1)))

    System.exit(if (job.waitForCompletion(true)) 0 else 1)
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 