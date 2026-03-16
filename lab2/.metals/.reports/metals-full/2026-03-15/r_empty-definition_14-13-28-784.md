error id: file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala:
file:///C:/Users/Admin/Documents/Work/BigData/lab2/lab2/src/main/scala/MapReduce.scala
empty definition using pc, found symbol in pc: 
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -outputValue.
	 -outputValue#
	 -outputValue().
	 -scala/Predef.outputValue.
	 -scala/Predef.outputValue#
	 -scala/Predef.outputValue().
offset: 1148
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

        println(s"Map Debug: $state -> $month -> $style -> $sku -> $size")
        if(!LowerSize.contains(size))
        {
            outputKey.set(state + "|" + month + "|" + style)
            outputValue.set(sku)
            context.write(outputKey,outputValue@@)
        }
    }
}

object TestMapper {

  def mapper(line:String): Option[(String,String)] = {

    val parts = line.split(",")

    val state = parts(17)
    val month = parts(2).split("-")(0)
    val style = parts(7)
    val sku = parts(8)
    val size = parts(10)

    val lowerSize = Set("XS","S","M","L","XL")

    if(!lowerSize.contains(size)){
        val key = state + "|" + month + "|" + style
        return Some((key,sku))
    }

    None
  }

  def main(args:Array[String]):Unit={

    val file = "data/input.csv"

    for(line <- Source.fromFile(file).getLines()){

        val result = mapper(line)

        result match {

          case Some((k,v)) =>
            println(s"EMIT -> $k -> $v")

          case None =>
            println("FILTERED")

        }

    }

  }

}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 