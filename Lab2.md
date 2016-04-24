#背景知识
想像你正在使用google或者某度来搜索编译原理课后答案，这个时候“编译原理课后答案”八个字是你的关键字，搜索的结果是列出了包含这个关键字的众多网页（当然，实际的浏览器中显然还要进行排序），这就是倒排索引，说白了，也就是根据内容查文档。

#不带词频属性的倒排索引
##思路介绍
这是最简单的倒排索引，简单来说，思路就是在map过程中得到word以及文档名和在文档中的偏移量（其出现位置相对于首地址的偏移）
也就是<word,filename#offset>的格式；然后通过reduce过程将同一word所在的文档归到一起，最后产生<word,doc1#offset1;doc2#offset2...>
的格式。废话不多说，直接放代码。

##代码实现

```
import java.io.IOException;
//import java.util.ArrayList;
//import java.util.Collections;
import java.util.Iterator;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

class InvertedIndexMapper extends Mapper<Object, Text, Text, Text> {
	protected void map( Object key, Text value, Context context )
			throws IOException,InterruptedException {
		// 使用LineRecordReader： key是line offset， value是string
		FileSplit fileSplit = (FileSplit)context.getInputSplit();
		String fileName = fileSplit.getPath().getName();
		Text word = new Text();
		Text fileName_lineOffset = new Text(fileName + "#" + key.toString());
		StringTokenizer itr = new StringTokenizer( value.toString() );
		while ( itr.hasMoreTokens() ) {
			word.set(itr.nextToken());
			context.write(word,fileName_lineOffset);
		}
	}
}

class InvertedIndexReducer extends Reducer<Text, Text, Text, Text> {
	protected void reduce( Text key, Iterable<Text> values, Context context )
			throws IOException,InterruptedException {
		/*ArrayList<Text> docs = new ArrayList<Text>();
		for (Text t : values) 
			docs.add(t);
		Collections.sort(docs);
		Iterator<Text> it = docs.iterator();*/
		Iterator<Text> it = values.iterator();
		StringBuilder all = new StringBuilder();
		if (it.hasNext())
			all.append( it.next().toString() );
		while ( it.hasNext() ) {
			all.append(";");
			all.append(it.next().toString());
		}
		context.write(key,new Text(all.toString()));
}
} // 最终输出键值对示例： ( “fish”, “doc1#0; doc1#8;doc2#0;doc2#8” )

public class InvertedIndexer {
	public static void main(String[] args){
		try {
			Configuration conf = new Configuration();
			Job job = new Job(conf, "invert index");
			job.setJarByClass(InvertedIndexer.class);
			job.setInputFormatClass(TextInputFormat.class);
			job.setMapperClass(InvertedIndexMapper.class);
			job.setReducerClass(InvertedIndexReducer.class);
			job.setOutputKeyClass(Text.class);
			job.setOutputValueClass(Text.class);	
			FileInputFormat.addInputPath(job,new Path(args[0]));
			FileOutputFormat.setOutputPath(job,new Path(args[1]));
			System.exit(job.waitForCompletion(true) ? 0 : 1);
		} catch (Exception e) {
			e.printStackTrace();
		}
	}
}
```
#带词频属性的倒排索引
前面也说了，真实的倒排索引是带词频属性（即出现的词频啊，平均出现次数啊等等的性质）的，因此要更加复杂。

##概念及说明
1、stop_words
有些词在搜索的时候没有必要进行倒排索引，比如说is of等等这样的词，因此就需要设置一张停词表使得算法再倒排索引的时候把这些词忽略掉。
2、

##代码实现及相关注解

```

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.filecache.DistributedCache;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.partition.HashPartitioner;


class InvertedIndexMapper extends Mapper<Object, Text, Text, IntWritable> {
	private Set<String> stopwords;//停词表
	private Path[] localFiles;
	/*
        setup函数是用来读取停词表文件
        */
	public void setup(Context context) throws IOException,InterruptedException{
		stopwords = new TreeSet<String>();
		Configuration configuration = context.getConfiguration();
		localFiles = DistributedCache.getLocalCacheFiles(configuration);
		for(int i = 0;i < localFiles.length;i++){
			String line;
			BufferedReader brBufferedReader = new BufferedReader(new FileReader(localFiles[i].toString()));
			while((line = brBufferedReader.readLine()) != null){
				StringTokenizer itrStringTokenizer = new StringTokenizer(line);
				while(itrStringTokenizer.hasMoreTokens()){
					stopwords.add(itrStringTokenizer.nextToken());
				}
			}
			brBufferedReader.close();
		}
	}
	/*
        map过程
        */
	protected void map( Object key, Text value,Context context)
			throws IOException,InterruptedException {
		
		FileSplit fileSplit = (FileSplit) context.getInputSplit();
		String completeFileName = fileSplit.getPath().getName();//获得了完整的文件名
		int dotIndex = completeFileName.indexOf(".");
		String fileName = completeFileName.substring(0, dotIndex);//把文件名中的.txt.segmented去掉
		String tempString = new String();
		String lineString = value.toString().toLowerCase();
		StringTokenizer itrStringTokenizer = new StringTokenizer(lineString);
		while(itrStringTokenizer.hasMoreTokens()){
			tempString = itrStringTokenizer.nextToken();
			if(!stopwords.contains(tempString)){//判断不属于停词表中的文件
				Text word = new Text();
				word.set(tempString + "#" + fileName);
				context.write(word, new IntWritable(1));
				System.out.println("map:"+word);
			}
		}
	}
}

class SumCombiner extends  Reducer<Text,IntWritable,Text,IntWritable>{
	private IntWritable resultIntWritable = new IntWritable();
	public void reduce (Text key,Iterable<IntWritable> values,Context context)
		throws IOException,InterruptedException {
		int sum = 0;
		for(IntWritable valIntWritable : values){
			sum += valIntWritable.get();
		}
		resultIntWritable.set(sum);
		context.write(key, resultIntWritable);
	}
}

class NewPartitioner extends HashPartitioner<Text, IntWritable>{
	public int getPartition(Text key,IntWritable value,int numReduceTasks){
		String term = new String();
		term  = key.toString().split(",")[0];
		return super.getPartition(new Text(term), value, numReduceTasks);
	}
}

class InvertedIndexReducer extends Reducer<Text,IntWritable, Text, Text> {
	private Text word1 = new Text();
	private Text word2 = new Text();
	String temp = new String();
	static Text currentItem = new Text(" ");
	static ArrayList<String> postingList = new ArrayList<String>();
	private int fileCount = 0;
	
	protected void reduce( Text key, Iterable<IntWritable> values, Context context )
			throws IOException,InterruptedException {
		
		int sum = 0;
		word1.set(key.toString().split("#")[0]);
		temp = key.toString().split("#")[1];
		for(IntWritable valIntWritable : values){
			sum += valIntWritable.get();
		}
		fileCount++;
		word2.set(temp + ":" + sum + ";");
		if(!currentItem.equals(word1) && !currentItem.equals("")){
			StringBuilder outBuilder = new StringBuilder();
			int count = 0;
			for(String p: postingList){
				outBuilder.append(p);
			//	outBuilder.append(";");
				count += Integer.parseInt(p.substring(p.indexOf(":")+1, p.indexOf(";")).trim());
			}
			StringBuilder outputStringBuilder = new StringBuilder();
			outputStringBuilder.append((float)((float)count/(float)fileCount) + "," + outBuilder);
			if(count > 0)
				context.write(currentItem, new Text(outputStringBuilder.toString()));
			fileCount = 0;
			postingList = new ArrayList<String>();
		}
		currentItem = new Text(word1);
		postingList.add(word2.toString());
	}
	/*
        cleanup函数一般是空的，但是这个算法中为了输出最后一个单词的posting，因此填写了cleanup
        */
	public void cleanup(Context context) throws IOException,InterruptedException{
		StringBuilder outBuilder = new StringBuilder();
		int count = 0;
		fileCount++;
		for(String p : postingList){
			outBuilder.append(p);
		//	outBuilder.append(";");
			count += Integer.parseInt(p.substring(p.indexOf(":")+1, p.indexOf(";")).trim());
		}
		StringBuilder outputStringBuilder = new StringBuilder();
		outputStringBuilder.append((float)((float)count/(float)fileCount) + "," + outBuilder);
		if(count > 0){
			context.write(currentItem, new Text(outputStringBuilder.toString()));
		}
	}
} 

public class InvertedIndexer {
	public static void main(String[] args){
		try {
			Configuration conf = new Configuration();
			DistributedCache.addCacheFile(new URI("hdfs://localhost:9000/user/xiaohei/stop_words.txt"), conf);
			//URI是停词表在hdfs上的地址
                      
                        Job job = new Job(conf, "invert index");
			job.setJarByClass(InvertedIndexer.class);
			
			job.setInputFormatClass(TextInputFormat.class);
			
			job.setMapperClass(InvertedIndexMapper.class);
			job.setCombinerClass(SumCombiner.class);
			job.setReducerClass(InvertedIndexReducer.class);
			job.setPartitionerClass(NewPartitioner.class);
			
			job.setMapOutputKeyClass(Text.class);
			job.setMapOutputValueClass(IntWritable.class);
			
			job.setOutputKeyClass(Text.class);
			job.setOutputValueClass(Text.class);	
			
			FileInputFormat.addInputPath(job,new Path(args[0]));
			FileOutputFormat.setOutputPath(job,new Path(args[1]));
			System.exit(job.waitForCompletion(true) ? 0 : 1);
		} catch (Exception e) {
			e.printStackTrace();
		}
	}
}

```

##运行方式：
1、开启hadoop：
```
start-all.sh
```

2、jps命令检查6个节点是否正确启动：
```
jps
```

3、把输入文件放到hdfs的input里面

4、运行：
```
hadoop jar inverted_index_term.jar input output
```

5、查看结果：
```
hadoop fs -cat output/*
```

##inverted_index_term.jar文件下载：
[inverted_index_term](http://pan.baidu.com/s/1kVvoZMR)

#参考资料
[简书上一个相关的实验，但实现方式不一样](http://www.jianshu.com/p/5e059dbad553)

[唔，据说是根据我们课本写出来的一个相关实验  但是不得不说他这个代码放上去之后弄得好差啊  只能看看](http://www.2cto.com/kf/201504/391308.html)

关于实验的一些思路啥的请看课本《深入理解大数据》，南京大学黄宜华。

