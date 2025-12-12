package com.tp.hadoop;


import java.io.IOException;


import com.tp.hadoop.StatsWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;


public class DataProfilerReducer extends Reducer<Text, StatsWritable, Text, Text> {


    @Override
    protected void reduce(Text key, Iterable<StatsWritable> values, Context context)
            throws IOException, InterruptedException {
        StatsWritable result = new StatsWritable(0L, 0L, 0L, 0.0);


        for (StatsWritable s : values) {
            result.merge(s);
        }

        long totalRecords = result.getTotalRecords();
        long validRecords = result.getValidRecords();
        long malformedRecords = totalRecords - validRecords;
        long fieldCountSum = result.getFieldCountSum();
        double amountSum = result.getAmountSum();


        double avgFieldsPerValid = (validRecords > 0) ? ((double) fieldCountSum) / validRecords : 0.0;


        context.write(new Text("TotalRecords"), new Text(String.valueOf(totalRecords)));
        context.write(new Text("ValidRecords"), new Text(String.valueOf(validRecords)));
        context.write(new Text("MalformedRecords"), new Text(String.valueOf(malformedRecords)));
        context.write(new Text("FieldCountSum"), new Text(String.valueOf(fieldCountSum)));
        context.write(new Text("AvgFieldsPerValidRecord"), new Text(String.format("%.3f", avgFieldsPerValid)));
        context.write(new Text("AmountSum"), new Text(String.format("%.2f", amountSum)));
    }
}