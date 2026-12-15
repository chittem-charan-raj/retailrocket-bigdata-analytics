package ecommerce

/** One row of RetailRocket events.csv:
  * timestamp(ms),visitorid,event(view|addtocart|transaction),itemid,transactionid
  */
case class Event(ts: Long, visitor: Long, event: String, item: Long, txn: Option[Long])

object Event {
  /** Parses a CSV line. Returns None for the header or malformed rows,
    * so it can be used directly inside RDD.flatMap. */
  def parse(line: String): Option[Event] = {
    val p = line.split(",", -1)
    if (p.length < 4 || p(0) == "timestamp") None
    else {
      try {
        val txn = if (p.length > 4 && p(4).trim.nonEmpty) Some(p(4).trim.toDouble.toLong) else None
        Some(Event(p(0).trim.toLong, p(1).trim.toLong, p(2).trim, p(3).trim.toLong, txn))
      } catch {
        case _: NumberFormatException => None
      }
    }
  }
}
