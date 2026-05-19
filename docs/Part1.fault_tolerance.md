\# Kafka 容错测试报告 

## 测试前 

主题 sensor-events 3分区，3副本，主节点均匀分布在 kafka1/kafka2/kafka3

![image-20260519083501824](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519083501824.png)
![image-20260519083510443](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519083510443.png)



## 测试中（停止 kafka2） 

分区主节点自动重新选举到存活节点，集群仍可用，无数据丢失 

![image-20260519083537287](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519083537287.png)

## 测试后（重启 kafka2） 

副本重新同步，集群恢复完整高可用状态

![image-20260519083628589](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519083628589.png)