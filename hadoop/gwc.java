import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;



public class gwc{

      public static class gmap extends Mapper<Object,Text,Text,IntWritable>{

		Text word = new Text();
		IntWritable x = new IntWritable(1);

		public void map(Object key,Text value,Context context) throws IOException,InterruptedException{

			StringTokenizer st = new StringTokenizer(value.toString());

			while(st.hasMoreTokens()) {

				word.set(st.nextToken());
				context.write(word,x);
			}

		}

      }

      public static class greduce extends  Reducer<Text,IntWritable,Text,IntWritable>{

		IntWritable x = new IntWritable();

		public void reduce(Text word,Iterable<IntWritable> itr,Context context) throws IOException,InterruptedException {

			int sum = 0;

                        for(IntWritable i : itr) {
                              sum+= i.get();
			}

			x.set(sum);

			context.write(word,x);

		}

	}

	public static void main(String[] args) throws Exception {

		Configuration cn = new Configuration();
		Job job = Job.getInstance(cn,"gwc");

		job.setJarByClass(gwc.class);
		job.setMapperClass(gmap.class);
		job.setReducerClass(greduce.class);
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(IntWritable.class);

		FileInputFormat.addInputPath(job,new Path(args[0]));
		FileOutputFormat.setOutputPath(job,new Path(args[1]));

		System.exit(job.waitForCompletion(true) ? 0 : 1);

	}




}





