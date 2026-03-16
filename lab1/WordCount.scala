import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.{IntWritable, LongWritable, Text}
import org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat

import java.lang.Iterable
import scala.collection.JavaConverters._

class WordMapper extends Mapper[LongWritable, Text, Text, IntWritable] {

  val one = new IntWritable(1)
  val outKey = new Text()

  // Set các chữ cái hợp lệ
  val validLetters = Set('f', 'i', 't', 'h', 'c', 'm', 'u', 's')

  override def map(
      key: LongWritable,
      value: Text,
      context: Mapper[LongWritable, Text, Text, IntWritable]#Context
  ): Unit = {

    val word = value.toString.trim
    if (word.nonEmpty) {
      val firstChar = word.charAt(0).toLower
      if (validLetters.contains(firstChar)) {
        outKey.set(firstChar.toString)
        context.write(outKey, one)
      }
    }
  }
}

class WordReducer extends Reducer[Text, IntWritable, Text, IntWritable] {

  override def reduce(
      key: Text,
      values: Iterable[IntWritable],
      context: Reducer[Text, IntWritable, Text, IntWritable]#Context
  ): Unit = {

    val sum = values.asScala.map(_.get).sum
    context.write(key, new IntWritable(sum))
  }
}

object WordCount {
  def main(args: Array[String]): Unit = {

    if (args.length != 2) {
      System.err.println("Usage: WordCount <input path> <output path>")
      System.exit(-1)
    }

    val conf = new Configuration()
    val job = Job.getInstance(conf, "Word Count HCMUS")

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
