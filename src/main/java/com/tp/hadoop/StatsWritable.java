package com.tp.hadoop;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class StatsWritable implements Writable {

    private long totalRecords;
    private long validRecords;
    private long fieldCountSum;
    private double amountSum;


    public StatsWritable() {}


    public StatsWritable(long totalRecords, long validRecords, long fieldCountSum, double amountSum) {
        this.totalRecords = totalRecords;
        this.validRecords = validRecords;
        this.fieldCountSum = fieldCountSum;
        this.amountSum = amountSum;
    }


    public void write(DataOutput out) throws IOException {
        out.writeLong(totalRecords);
        out.writeLong(validRecords);
        out.writeLong(fieldCountSum);
        out.writeDouble(amountSum);
    }


    public void readFields(DataInput in) throws IOException {
        totalRecords = in.readLong();
        validRecords = in.readLong();
        fieldCountSum = in.readLong();
        amountSum = in.readDouble();
    }

    public void merge(StatsWritable other) {
        this.totalRecords += other.totalRecords;
        this.validRecords += other.validRecords;
        this.fieldCountSum += other.fieldCountSum;
        this.amountSum += other.amountSum;
    }


    // getters
    public long getTotalRecords() { return totalRecords; }
    public long getValidRecords() { return validRecords; }
    public long getFieldCountSum() { return fieldCountSum; }
    public double getAmountSum() { return amountSum; }


    @Override
    public String toString() {
        return String.format("totalRecords=%d, validRecords=%d, fieldCountSum=%d, amountSum=%.2f",
                totalRecords, validRecords, fieldCountSum, amountSum);
    }
}
