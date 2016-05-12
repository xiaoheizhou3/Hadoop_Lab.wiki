#Lab3

本次实验配置环境超级恶心，简直想说脏话。囧rz。

##hadoop配置
把原本的hadoop-0.205.0更新到2.7.1.

##hbase

hbase-env.sh:
```
JAVA_HOME=/usr/java/jdk.1.8.0_77
HABSE_CLASSPATH=/home/xiaohei/hbase-1.1.4/lib:.

```
hbase-site.xml:
```
<property>
     <name>hbase.rootdir</name>
     <!-- 对应于hdfs中配置 micmiu.com -->
     <value>hdfs://localhost:9000/hbase</value>
</property>
<property>
     <name>hbase.cluster.distributed</name>
     <value>true</value>
</property>
```
##hive

首先安装mysql：
```
sudo apt-get install mysql-server
```

在mysql中新建用户hive

下载mysql-connector-XXXX.jar
直接去mysql官网下载

更改mysql配置文件
参照《深入理解大数据》作者黄宜化  P187的hive-site.xml

##总结
1、hbase和hive启动之前必须先启动hadoop,关闭的时候倒过来

2、一定不要忘了配置HBASE_CLASSPATH,不然会出现confiduration can`t find的错误


