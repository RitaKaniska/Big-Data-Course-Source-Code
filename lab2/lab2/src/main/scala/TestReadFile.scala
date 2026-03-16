import scala.io.Source

object TestRead {

  def main(args: Array[String]): Unit = {

    val file = "data/Amazon Sale Report.csv"

    val firstLine = Source.fromFile(file).getLines().next()

    println(firstLine)

  }

}
