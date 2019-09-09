## CLI (Command Line Interface)
OpenDXL Databus client can be invoked from command line interface (CLI) for testing or checking purposes. Executing CLI like a standard Java library with no arguments, the output shows the help:

```
$ java -jar opendxldatabusclient-java-sdk-<VERSION>.jar

ERROR: There are not options
Option (* = required)                  Description                            
---------------------                  -----------                            
* --brokers <String: broker list>      Comma-separated broker list:  Example: 
                                         broker1:port1,broker2:port2,...,     
                                         brokerN:portN                        
--cg <String: cg>                      The consumer group name.               
--config [String: config]              The producer/consumer configuration    
                                         list: Example: linger.ms=1000,batch. 
                                         size=100000,compression.type=lz4     
--consume-records <Integer: consume-   Consume Poll expected records. Number  
  records>                               of expected records.  (default: 1)   
--consume-timeout <Integer: consume-   Consume Poll Timeout. Time in ms that  
  timeout>                               the consumer waits for new records   
                                         during a consume operation.          
                                         Optional parameter, if absent, it    
                                         defaults to 5000 ms. (default: 15000)
--from-topic <String: from-topic>      Coma-separated topic name list to      
                                         consume. Example: topic1,topic2,..., 
                                         topicN                               
--headers [String: headers]            The producer headers:  (default: )     
--msg <String: message>                message to be produced                 
--operation <String: operation>      Operations: produce | consume          
--partition [String: partition]        The partition number:  (default: )     
--sharding-key [String: sharding-key]  Sharding key (default: )               
--tenant-group [String: tenant-group]  Tenant Group (default: )               
--to-topic <String: to-topic>          Topic name to produce
```

_Note:_ ```<String: FIELD>``` are mandatory placeholders which you should respectively replace with the correct field name. ```[String: FIELD]``` are optional placeholders which you should respectively replace with the correct field name. 

### Supported Operations
In order to get records from Databus client, the user has to invoke a few CLI operations. Operations arguments are placed after `--operation` option. For instance:
```
$ java -jar opendxldatabusclient-java-sdk-<VERSION>.jar --operation <OPERATION_ARGUMENT> ...
```
#### Operation Arguments
| Operation Arguments | Description                            |
| ------------------- | -------------------------------------- |
| `--produce`             | produce a message to a Kafka topic.    |
| `--consume`             | consume a message from a Kafka topic.  |

The invocation of CLI operations to get records is: `produce` -> `consume` . 
First of all, a message is needed to be produced to a topic and then start consuming it.

#### produce
It is an operation which produces a message to a specific broker with an associated topic. Optional arguments can be added to attach partition, sharding key, tenant group and headers. 

|Mandatory Arguments for produce | Description|
|------------ | ------------- |
|`--operation` | The operation name. In this case, always the operation name is `produce`|
|`--to-topic` | The topic name which will send the message.|
|`--msg` | The message payload.|
|`--brokers` | The brokers list comma separated. Host and ports.|

|Optional Arguments for produce | Description | Default value |
|------------ | ----- | ------- |
|`--partition` | The partition number, valid numbers for partition are >= 0.| Blank, which assignes any kafka valid partition created.|
|`--sharding-key` | The key associated to the message. | Blank with empty string|
|`--tenant-group` | The associated tenant group. | Blank with empty string|
|`--headers` | The associated producer headers. | Blank with empty string|
|`--config` | The producer configuration. For example: linger.ms=1000,batch.size=100000,compression.type=lz4 | Blank with empty string|
##### example
```
$ java -jar opendxlstreamingclient-java-sdk-<VERSION>.jar \
--operation produce \
--to-topic <TOPIC_NAME> \
--brokers <0.0.0.0>:<PORT> \
--msg <MESSAGE> \
--tenant-group <TENANT-GROUP> \ 
--sharding-key <KEY> \
--partition <PARTITION-NUMBER> \
```
```
{
    "code":"OK",
    "result": "SHARDING-KEY: <KEY> TOPICS:<TOPIC_NAME>-<TENANT-GROUP> PARTITION:<PARTITION-NUMBER> OFFSET:0",
    "options":{
        "[to-topic]":[<TOPIC_NAME>],
        "[brokers]":[<0.0.0.0>:<PORT> ],
        "[msg]":[<MESSAGE>],
        "[consume-timeout]":[15000],
        "[headers]":[""],
        "[cg]":[],
        "[sharding-key]":[<KEY>],
        "[from-topic]":[],
        "[tenant-group]":[<TENANT-GROUP>],
        "[partition]":[<PARTITION-NUMBER>],
        "[consume-records]":[1],
        "[operation]":["produce"],
        "[config]":[]
    }
}
```


#### consume
