package io.github.zzr20.realtimewarehouse.common.util;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.beanutils.BeanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.List;
import java.util.Set;

@Slf4j
public class HBaseUtil {

    public static Connection getHBaseConnection() throws IOException {
        Configuration conf = new Configuration();
        conf.set("hbase.zookeeper.quorum", Constant.HBASE_ZOOKEEPER_QUORUM);
        conf.set("hbase.zookeeper.property.clientPort", Constant.HBASE_ZOOKEEPER_PORT);
        Connection hbaseConn = ConnectionFactory.createConnection(conf);
        return hbaseConn;
    }

    public static void closeHBaseConn(Connection hbaseConn) throws IOException {
        if (hbaseConn != null && !hbaseConn.isClosed()) {
            hbaseConn.close();
        }
    }

    //获取异步操作HBase的连接对象
    public static AsyncConnection getHBaseAsyncConnection() throws Exception {
        Configuration conf = new Configuration();
        conf.set("hbase.zookeeper.quorum", Constant.HBASE_ZOOKEEPER_QUORUM);
        conf.set("hbase.zookeeper.property.clientPort", Constant.HBASE_ZOOKEEPER_PORT);
        AsyncConnection asyncConnection = ConnectionFactory.createAsyncConnection(conf).get();
        return asyncConnection;
    }
    //关闭异步操作HBase的连接对象
    public static void closeHBaseAsyncConnection(AsyncConnection asyncConnection) throws Exception {
        if (asyncConnection != null && !asyncConnection.isClosed()) {
            asyncConnection.close();
        }
    }

    //创建表
    public static void createHBaseTable(Connection hbaseConn,
                                        String nameSpace,
                                        String tableName,
                                        String... families) throws IOException {

        if (families.length < 1) {
            log.warn("HBase table {}:{} requires at least one column family", nameSpace, tableName);
            return;
        }
        TableName tableNameObj = TableName.valueOf(nameSpace, tableName);
        try (Admin admin = hbaseConn.getAdmin()) {
            if (admin.tableExists(tableNameObj)) {
                log.info("HBase table {}:{} already exists", nameSpace, tableName);
                return;
            }
            // 表的描述器
            TableDescriptorBuilder tableDescriptorBuilder = TableDescriptorBuilder.newBuilder(tableNameObj);
            // 列族描述器
            for (String family : families) {
                ColumnFamilyDescriptor cfDesc = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(family)).build();
                tableDescriptorBuilder.setColumnFamily(cfDesc);
            }
            admin.createTable(tableDescriptorBuilder.build());
            log.info("Created HBase table {}:{}", nameSpace, tableName);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
    //删除表


    public static void dropHBaseTable(Connection hbaseConn,
                                      String nameSpace,
                                      String tableName) throws IOException {
        try (Admin admin = hbaseConn.getAdmin()) {
            TableName tableNameObj = TableName.valueOf(nameSpace, tableName);
            if (!admin.tableExists(tableNameObj)) {
                log.info("HBase table {}:{} does not exist for drop", nameSpace, tableName);
                return;
            }
            admin.disableTable(tableNameObj);
            admin.deleteTable(tableNameObj);
            log.info("Dropped HBase table {}:{}", nameSpace, tableName);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void putrow(Connection hbaseConn, String nameSpace, String tableName, String rowkey, String family, JSONObject jsonObj) {
        TableName tableName1 = TableName.valueOf(nameSpace, tableName);
        try (Table table = hbaseConn.getTable(tableName1)) {

            Put put = new Put(Bytes.toBytes(rowkey));
            Set<String> columns = jsonObj.keySet();
            for (String s : columns) {
                String value = jsonObj.getString(s);
                if (StringUtils.isNotEmpty(value)) {
                    put.addColumn(Bytes.toBytes(family), Bytes.toBytes(s), Bytes.toBytes(value));
                }
            }

            table.put(put);
            log.debug("Put row {}:{} key={}", nameSpace, tableName, rowkey);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

    }


    public static void delrow(Connection hbaseConn, String nameSpace, String tableName, String rowkey) {
        TableName tableName1 = TableName.valueOf(nameSpace, tableName);
        try (Table table = hbaseConn.getTable(tableName1)) {
            Delete delete = new Delete(Bytes.toBytes(rowkey));
            table.delete(delete);
            log.debug("Deleted row {}:{} key={}", nameSpace, tableName, rowkey);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

    }

    //根据rowkey从HBase表中查询一行数据
    //tClass 将查询的一行数据封装的类型
    //isUnderlineToCamel 是否将下划线转化为驼峰命名
    public static <T>T getRow(Connection hbaseConn, String nameSpace, String tableName, String rowkey,Class<T> tClass, boolean... isUnderlineToCamel) {
        boolean defaultIsUToC = false;
        if (isUnderlineToCamel.length > 0) {
            defaultIsUToC = isUnderlineToCamel[0];
        }
        TableName tableobj = TableName.valueOf(nameSpace, tableName);
        try(Table table = hbaseConn.getTable(tableobj)) {
            Get get = new Get(Bytes.toBytes(rowkey));
            Result result = table.get(get);
            List<Cell> cells = result.listCells();
            if (cells != null && cells.size() > 0) {
                //定义一个对象，用来封装查询出来的一行数据
                T obj = tClass.newInstance();
                for (Cell cell : cells) {
                    //cell.getFamilyArray()
                    String columnname = Bytes.toString(CellUtil.cloneQualifier(cell));
                    String columnvalue = Bytes.toString(CellUtil.cloneValue(cell));
                    if (defaultIsUToC) {
                        columnname = JdbcUtil.underlineToCamel(columnname);
                    }
                    BeanUtils.setProperty(obj, columnname, columnvalue);
                }
                return obj;
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return null;
    }

    //以异步的方式从HBase维度表中查询维度数据
    public static JSONObject readDimAsync(AsyncConnection asyncConnection,String nameSpace,String tableName,String rowkey) throws Exception {
        TableName tableObj = TableName.valueOf(nameSpace, tableName);
        AsyncTable<AdvancedScanResultConsumer> asyncTable = asyncConnection.getTable(tableObj);
        Get get = new Get(Bytes.toBytes(rowkey));
        Result result = asyncTable.get(get).get();
        List<Cell> cells = result.listCells();
        if (cells != null && cells.size() > 0) {
            JSONObject jsonObject = new JSONObject();
            for (Cell cell : cells) {
                String columnname = Bytes.toString(CellUtil.cloneQualifier(cell));
                String columnvalue = Bytes.toString(CellUtil.cloneValue(cell));
                jsonObject.put(columnname, columnvalue);
            }
            return jsonObject;
        }
        return null;
    }
}
