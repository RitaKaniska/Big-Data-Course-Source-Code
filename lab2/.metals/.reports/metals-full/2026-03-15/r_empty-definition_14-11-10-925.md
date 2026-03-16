error id: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala:scala/Predef.println(+1).
file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
empty definition using pc, found symbol in pc: 
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -println.
	 -println#
	 -println().
	 -scala/Predef.println.
	 -scala/Predef.println#
	 -scala/Predef.println().
offset: 892
uri: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
text:
```scala
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat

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

        @@println("Map Debug: $state -> $month -> $")
        if(!LowerSize.contains(size))
        {
            outputKey += new Text(state + "|" + "|" style)
            outputValue += new Text(sku)
        }
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 