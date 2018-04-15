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
1. 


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

