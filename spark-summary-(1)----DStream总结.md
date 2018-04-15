Welcome to the tengyiwei wiki!
# 1. DStream 说明

- spark对数据流的表示

DStream(Discretized Stream)是spark streaming中到基本抽象,它用来表示一个持续数据流的连续RDD序列.

- 产生DStream的两种方法

(1)从实时数据中产生

DStream可以通过org.apache.spark.streaming.StreamingContext类从实时数据(such as, data from TCP sockets, Kafka, Flume, etc)中创建.

(2) 通过DStream treansform变换产生
DStream也可以通过map,window和reduceByKeyAndWindow已经存在的DStream变换得到.当一个spark streaming程序运行时,每个DStream周期性T通过实时数据或通过一个父DStream变换RDD产生一个RDD.

- DStream的操作

(1)DStream的基本操作

DStream抽象类类包含了可以应用到所有DStream类型中的基本到操作,比如map,filter和window.



***
[DStream api](http://spark.apache.org/docs/1.6.0/api/scala/index.html#org.apache.spark.streaming.dstream.DStream)

> DStream缓存类操作

[1] def cache(): DStream[T] 
用默认的级别(MEMORY_ONLY_SER)持久化DStream中的RDD

[2] def persist(): DStream[T] 
用默认的级别(MEMORY_ONLY_SER)持久化DStream中的RDD

[3] def persist(level: StorageLevel): DStream[T] 
用指定到持久化级别持久化DStream中RDD

> DStream计数类操作

[1] def count(): DStream[Long] 

通过对计算DStream中每个RDD的计数,返回一个新的DStream,其中每个RDD仅有一个单元素.
即对RDD计数.

[2] def countByValue(numPartitions: Int = ssc.sc.defaultParallelism)(implicit ord: Ordering[T] = null): DStream[(T, Long)] 

返回一个新的DStream,其中每个RDD包含了对计算DStream中每个RDD中唯一元素的计数.
即对RDD中不同值的计数.

[3] def countByValueAndWindow(windowDuration: Duration, slideDuration: Duration, numPartitions: Int = ssc.sc.defaultParallelism)(implicit ord: Ordering[T] = null): DStream[(T, Long)]

类似于上面countByValue接口,只不过增加了时间的概念.
即基于时间滑动窗口的不同值到计数.

[4] def countByWindow(windowDuration: Duration, slideDuration: Duration): DStream[Long]

类似于上述接口[1],增加了时间的概念.
即基于时间滑动窗口到RDD元素计数.

> DStream聚合类操作

[1] def reduce(reduceFunc: (T, T) ⇒ T): DStream[T] 

通过聚合DStream中每个RDD,产生一个新的DStream,其中每个RDD仅有一个元素.

[2] def reduceByWindow(reduceFunc: (T, T) ⇒ T, : (T, T) ⇒ T, windowDuration: Duration, slideDuration: Duration): DStream[T] 

类似于上述接口[1],增加了时间滑动窗口的概念.这个接口仅能用于可以逆向聚合的情况,在此种情况下比下面的高效.
```
1. reduce the new values that entered the window (e.g., adding new counts) 
2. "inverse reduce" the old values that left the window (e.g., subtracting old counts) 

This is more efficient than reduceByWindow without "inverse reduce" function. However, it is applicable to only "invertible reduce functions".
```

[3] def reduceByWindow(reduceFunc: (T, T) ⇒ T, windowDuration: Duration, slideDuration: Duration): DStream[T] 

类似上述接口[2],效率不如上面到的接口,但是使用范围更广.

> DStream映射类操作

[1] def map[U](mapFunc: (T) ⇒ U)(implicit arg0: ClassTag[U]): DStream[U] 

将mapFunc应用到计算DStream中的每个元素,产生新的DStream.

[2] def mapPartitions[U](mapPartFunc: (Iterator[T]) ⇒ Iterator[U], preservePartitioning: Boolean = false)(implicit arg0: ClassTag[U]): DStream[U] 

类似于上述接口[1],将mapPartFunc应用到计算DStream中的每个RDD,产生新的DStream中的RDD.

[3] def filter(filterFunc: (T) ⇒ Boolean): DStream[T]

返回新的DStream,其中的元素满足filterFunc.

[4] def flatMap[U](flatMapFunc: (T) ⇒ Traversable[U])(implicit arg0: ClassTag[U]): DStream[U] 

类似于上述接口[1],将flatMapFunc应用到计算DStream中的每个元素,然后展平得到的新DStream.

> DStream遍历及输出

[1] def foreachRDD(foreachFunc: (RDD[T], Time) ⇒ Unit): Unit 

DStream物化存储.

[2] def foreachRDD(foreachFunc: (RDD[T]) ⇒ Unit): Unit 

DStream物化存储.

[3] def print(num: Int): Unit

打印计算DStream中每个RDD的前num个元素.

[4] def print(): Unit 

打印计算DStream中每个RDD的前10个元素.

[5] def saveAsObjectFiles(prefix: String, suffix: String = ""): Unit 

每个batch间隔保存DStream中每个RDD到"prefix-TIME_IN_MS.suffix"命名规则的文件中,其中数据是序列化对象格式.

[6] def saveAsTextFiles(prefix: String, suffix: String = ""): Unit 

同上述接口[5],只是对象序列化成串,文件根式是text.


> DStream窗口操作

[1] def window(windowDuration: Duration, slideDuration: Duration): DStream[T] 

[2] def window(windowDuration: Duration): DStream[T]  

> DStream基于RDD的transform操作

[1] def transform[U](transformFunc: (RDD[T], Time) ⇒ RDD[U])(implicit arg0: ClassTag[U]): DStream[U] 

[2] def transform[U](transformFunc: (RDD[T]) ⇒ RDD[U])(implicit arg0: ClassTag[U]): DStream[U] 

[3] def transformWith[U, V](other: DStream[U], transformFunc: (RDD[T], RDD[U], Time) ⇒ RDD[V])(implicit arg0: ClassTag[U], arg1: ClassTag[V]): DStream[V] 
 
[4] def transformWith[U, V](other: DStream[U], transformFunc: (RDD[T], RDD[U]) ⇒ RDD[V])(implicit arg0: ClassTag[U], arg1: ClassTag[V]): DStream[V] 

> DStream分区操作

[1] def glom(): DStream[Array[T]] 

[2] def repartition(numPartitions: Int): DStream[T] 

> DStream其他操作

[1] def slice(fromTime: Time, toTime: Time): Seq[RDD[T]] 

[2] def slice(interval: Interval): Seq[RDD[T]] 

[3] def union(that: DStream[T]): DStream[T] 

[4] def checkpoint(interval: Duration): DStream[T] 

[5] def context: StreamingContext 

***


(2)pairs类型的DStream的操作

除此之外,org.apache.spark.streaming.dstream.PairDStreamFunctions类包含了仅仅可以应用到KV类型DStream的方法,比如groupByKeyAndWindow和join.这些操作可以通过隐式变换自动的在任意的pair类型DStream(e.g., DStream[(Int, Int)])应用.

- DStream特征

DStream内部特有的一些基本到属性:

(1)parentDstream:DStream依赖到其他DStream列表;

(2)时间间隔:DStream产生RDD的到时间间隔;

(3)计算函数:每个时间间隔后产生RDD的函数.


```
abstract class DStream[T: ClassTag] (
    @transient private[streaming] var ssc: StreamingContext
  ) extends Serializable with Logging {

  validateAtInit()

  // =======================================================================
  // Methods that should be implemented by subclasses of DStream
  // =======================================================================

  /** Time interval after which the DStream generates a RDD */
  def slideDuration: Duration

  /** List of parent DStreams on which this DStream depends on */
  def dependencies: List[DStream[_]]

  /** Method that generates a RDD for the given time */
  def compute(validTime: Time): Option[RDD[T]]


...
}
```

# 2. DStream 子类

# 3. DStream 实例


# 参考

# 其他偶遇

[腾讯区块链方案白皮书](www.cbdio.com/BigData/2017-04/25/content_5503014.htm)

[以太坊区块链白皮书](https://blog.csdn.net/xxxslinyue/article/details/70881042)

[对于区块链的商业潜力与局限，京东、亚马逊们如何接招？](https://github.com/tywe/tengyiwei/wiki/spark-summary-(1)----DStream总结/_edit)
