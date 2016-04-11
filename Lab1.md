#大数据Lab1报告

>姓名：周晓伟    学号 131220041  邮箱：zblackcater@163.com

##实验目的：

掌握Hadoop伪分布式集群的安装使用的基本方法，并且编写第一个简单的wordCount的程序。

##实验过程：

###1.下载hadoop和java


Hadoop:http://archive.apache.org/dist/hadoop/core/hadoop-0.20.205.0/

Java:http://www.oracle.com/technetwork/java/javase/downloads/jdk8-downloads-2133151.html

###2.安装ssh
####<1>安装ssh

	sudo apt-get install openssh-server


####<2>生成公钥

	ssh-keygen  -t  rsa -P '' -f  ~/.ssh/id_rsa

####<3>授权

	cat  ~/.ssh/id_rsa.pub  >>  ~/.ssh/authorized_keys

>此处可以通过`ssh localhost`命令来验证配置ssh是否成功

###3.配置环境变量
####<1>在主目录下新建一个文件.bash_profile:

	vi ~/.bash_profile	

####<2>在其中加入以下内容：

	PATH=$PATH:$HOME/bin 
	export JAVA_HOME=/usr/java/java-1.6.0 
	export HADOOP_HOME=/home/hadoop/hadoop_installs/hadoop-0.20.1
	export PATH=$PATH:$JAVA_HOME/bin:$HADOOP_HOME/bin
	export CLASSPATH=$JAVA_HOME/lib:.

>Notice:此处JAVA_HOME和HADOOP_HOME要根据自己的文件位置进行修改

####<3>使设置生效

	source ~/.bash_profile

###4.配置hadoop
####<1>首先在hadoop_env.sh中配置好JAVA_HOME,同样要用source 命令使之生效

>Notice:在这里为了后面配置方便，我们先在hadoop目录下新建几个文件：

>
    mkdir tmp
    mkdir hdfs/name
    mkdir hdfs/data    


####<2>配置core-site.xml:
```
<configuration>
    <property>
        <name>fs.default.name</name>
        <value>hdfs://localhost:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>/usr/local/hadoop/tmp</value>
    </property>
</configuration>
```
####<3>配置hdfs-site.xml:
```
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>1</value>
    </property>
    <property>
        <name>dfs.name.dir</name>
        <value>/usr/local/hadoop/hdfs/name</value>
    </property>
    <property>
        <name>dfs.data.dir</name>
        <value>/usr/local/hadoop/hdfs/data</value>
    </property>
</configuration>
```
####<4>配置mapred-site.xml:
```
<configuration>
    <property>
        <name>mapred.job.tracker</name>
        <value>localhost:9001</value>
    </property>
</configuration>
```
###5.格式化namenode
```
hadoop namenode -format
```

>Notice:此处可能会有`hadoop:command not found`的错误，这种错误一般是因为之前没有`source ～/.bash_profile`引起的。也可以进入hadoop目录下，使用`bin/hadoop namenode -format`

然后看到“has been succeessfully formatted”的字样说明节点初始化成功了。

>Notice: 此处成功了之后不要多次的再进行格式化，否则容易产生后面启动节点时候的问题

###6.启动和关闭hadoop

启动命令：
```
start-all.sh
```
启动后，运行java的jps命令应该可以看到有6个进程：
1. 	namenode
2. 	secondarynamenode
3. 	datanode
4. 	jps
5. 	jodtracker
6. 	tasktracker
>Notice:少任何一个都说明有错误。

也可以浏览器打开以下几个链接：

作用 | 地址
----------- | ---------
Hadoop界面 | http://localhost:50030/
Tasktracker状态 | http://localhost:50060/
Hadoop DFS状态 | http://localhost:50070/


###7.测试
####<1>在hdfs中创建input文件夹：
```
hadoop dfs -mkdir input
```

####<2>在input中放一些文件：
```
hadoop dfs -copyFromLocal ~/test/* input
```
>第一个目录是本地文件目录，第二个是目标文件夹

####<3>运行
```
hadoop jar hadoop-example-1.0.2.jar wordcount input output
```
>output文件不能提前创建，必须在运行的时候由程序创建

>hadoop-example-1.0.2.jar是Hadoop自带的wordcount的程序，在hadoop目录下可以找到

####<4>查看结果：
```
hadoop dfs -cat output/*
```

程序运行状态：

![](http://a2.qpic.cn/psb?/V13YH7W402XUsU/JXzxi4Q0sJXKKcpL*.FRLZETI4rI..j2dqtBQqNDzHs!/m/dHEBAAAAAAAAnull&bo=AwWAAgAAAAAFB6A!&rf=photolist&t=5)

![]
(http://a1.qpic.cn/psb?/V13YH7W402XUsU/ptwhAHYqRh3zac19dKutDPM4.2vyGUQ.WI.1ijAkBIQ!/m/dHABAAAAAAAAnull&bo=ZgQZAQAAAAABB1o!&rf=photolist&t=5)

程序运行时的输出：

![]
(http://a1.qpic.cn/psb?/V13YH7W402XUsU/U0mMVq3IMnqduVRwqhJcmCJlAPTAl822tszVRr7voIw!/m/dOQAAAAAAAAAnull&bo=YATZAAAAAAABB50!&rf=photolist&t=5)

###8.关闭hadoop
```
stop-all.sh
```
###9.wordcount程序的编写
完全按照讲义上进行就好了，并没有什么难度，不再赘述
##实验中遇到的问题
本次实验主要是配置环境，主要是一些细节上的问题。
###环境变量的配置
一开始的时候没有搞懂这一块，发现每一个教程都不相同，后来发现其实要根据自己的文件的具体为止来改，可以通过`java -version`和`hadoop -version`命令来验证环境变量是否配置正确了。
###hadoop的配置
因为实验讲义并没有给出如何配置的说明，我只好查找了教程，然后很不幸一开始找到的教程有问题，并没有配置成功，后来又多方查看博客进行尝试才成功配置好
###Datanode无法启动
这个问题是本次遇到的最大的问题，我查了很多资料，有各种各样的说法(多次进行格式化节点、之前运行过不同版本的hadoop，防火墙阻止了端口、文件权限有问题、namespaceid不一致等等)。最后我是查看了hadoop目录下的logs文件才确定了原因（把datanode的namespaceid手动改成与namenode一致）。

>Notice:需要说明的是每个人的问题可能都不一样，因此强烈建议直接去看日志文件，这样可以直接定位错误

##参考资料
###关于hadoop安装过程：
http://blog.csdn.net/hitwengqi/article/details/8008203
###安装过程中的错误：
http://sjsky.iteye.com/blog/1124545

http://blog.csdn.net/zuiaituantuan/article/details/6533867

http://blog.sina.com.cn/s/blog_4c248c5801014nd1.html

http://blog.pureisle.net/archives/1687.html

http://blog.sina.com.cn/s/blog_9eaf28f90102uxlk.html
###hdfs常用命令：
http://blog.sina.com.cn/s/blog_67331d610102v3wl.html
