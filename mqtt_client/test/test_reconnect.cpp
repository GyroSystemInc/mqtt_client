/*
Tests for what MqttClient does when the connection to the broker is
(re-)established and when it is destroyed. They need a ROS master, but no
MQTT broker: the MQTT client is never connected and the subscriptions requested
in connected() are recorded instead of sent.
*/

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <mqtt/async_client.h>
#include <mqtt_client/MqttClient.h>
#include <mqtt_client_interfaces/RosMsgType.h>
#include <ros/ros.h>
#include <std_msgs/String.h>


namespace mqtt_client {

static const std::string kTypeTopicPrefix = "mqtt_client/ros_msg_type/";


class TestableMqttClient : public MqttClient {

 public:
  TestableMqttClient() {
    // never connected: only used for its server URI in log messages
    client_ = std::make_shared<mqtt::async_client>("tcp://127.0.0.1:1", "");
  }

  void addTopic(const std::string& mqtt_topic, const bool primitive = false) {
    Mqtt2RosInterface& mqtt2ros = mqtt2ros_[mqtt_topic];
    mqtt2ros.primitive = primitive;
    mqtt2ros.ros.topic = "/test/" + mqtt_topic;
  }

  // delivers the ROS message type of std_msgs/String for an MQTT topic, as
  // a bridge that sends on that topic would publish it
  void receiveType(const std::string& mqtt_topic, const bool stamped = false) {
    mqtt_client_interfaces::RosMsgType type;
    type.md5 = ros::message_traits::MD5Sum<std_msgs::String>::value();
    type.name = ros::message_traits::DataType<std_msgs::String>::value();
    type.definition =
      ros::message_traits::Definition<std_msgs::String>::value();
    type.stamped = stamped;

    const uint32_t length = ros::serialization::serializationLength(type);
    std::vector<uint8_t> buffer(length);
    ros::serialization::OStream stream(buffer.data(), length);
    ros::serialization::serialize(stream, type);
    message_arrived(mqtt::make_message(kTypeTopicPrefix + mqtt_topic,
                                       buffer.data(), buffer.size()));
  }

  void connect() { connected(""); }
  bool isConnected() const { return is_connected_; }

  std::vector<std::string> subscribed;  ///< topics in the order requested
  std::string fail_topic;               ///< subscribing this topic throws
  bool fail_all = false;                ///< subscribing any topic throws

 protected:
  void subscribeMqttTopic(const std::string& mqtt_topic, int) override {
    subscribed.push_back(mqtt_topic);
    if (fail_all || mqtt_topic == fail_topic) throw mqtt::exception(-3);
  }
};


// index of a topic in the list of subscribed topics, -1 if not subscribed
static int indexOf(const std::vector<std::string>& topics,
                   const std::string& topic) {
  for (size_t i = 0; i < topics.size(); i++)
    if (topics[i] == topic) return static_cast<int>(i);
  return -1;
}


TEST(Reconnect, firstConnectionSubscribesOnlyTypeTopic) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.connect();

  EXPECT_TRUE(client.isConnected());
  ASSERT_EQ(1u, client.subscribed.size());
  EXPECT_EQ(kTypeTopicPrefix + "amr", client.subscribed[0]);
}


TEST(Reconnect, primitiveTopicIsSubscribedDirectly) {

  TestableMqttClient client;
  client.addTopic("amr", true);
  client.connect();

  ASSERT_EQ(1u, client.subscribed.size());
  EXPECT_EQ("amr", client.subscribed[0]);
}


// the data topic is only subscribed once the type is known
TEST(Reconnect, typeMessageSubscribesDataTopic) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.receiveType("amr");

  ASSERT_EQ(1u, client.subscribed.size());
  EXPECT_EQ("amr", client.subscribed[0]);
}


// the same type again (periodic resend) changes nothing
TEST(Reconnect, repeatedTypeMessageDoesNotSubscribeAgain) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.receiveType("amr");
  client.receiveType("amr");

  EXPECT_EQ(1u, client.subscribed.size());
}


// the retained type has to arrive before any data, so that a type that
// changed while disconnected is known before data is decoded
TEST(Reconnect, knownTypeSubscribesTypeTopicBeforeDataTopic) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.receiveType("amr");
  client.subscribed.clear();
  client.connect();

  const int type_index = indexOf(client.subscribed, kTypeTopicPrefix + "amr");
  const int data_index = indexOf(client.subscribed, "amr");
  ASSERT_EQ(2u, client.subscribed.size());
  ASSERT_GE(type_index, 0);
  ASSERT_GE(data_index, 0);
  EXPECT_LT(type_index, data_index);
}


// connected() runs on the MQTT client's thread, where an exception that
// escapes terminates the node
TEST(Reconnect, subscribeFailureDoesNotEscape) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.fail_all = true;

  EXPECT_NO_THROW(client.connect());
  EXPECT_TRUE(client.isConnected());
}


// message_arrived() runs on the MQTT client's thread as well; the data topic
// that could not be subscribed is subscribed on the next connection
TEST(Reconnect, typeMessageSubscribeFailureDoesNotEscape) {

  TestableMqttClient client;
  client.addTopic("amr");
  client.fail_all = true;
  EXPECT_NO_THROW(client.receiveType("amr"));

  client.fail_all = false;
  client.subscribed.clear();
  client.connect();
  EXPECT_GE(indexOf(client.subscribed, "amr"), 0);
}


TEST(Reconnect, subscribeFailureDoesNotSkipOtherTopics) {

  TestableMqttClient client;
  client.addTopic("a");
  client.addTopic("b");
  client.addTopic("c");
  client.fail_topic = kTypeTopicPrefix + "a";

  EXPECT_NO_THROW(client.connect());
  EXPECT_GE(indexOf(client.subscribed, kTypeTopicPrefix + "b"), 0);
  EXPECT_GE(indexOf(client.subscribed, kTypeTopicPrefix + "c"), 0);
}


// the real MQTT client, not connected, is what a subscription meets when the
// connection drops again right after it was established
TEST(Reconnect, subscribeWithoutConnectionDoesNotEscape) {

  class Unconnected : public MqttClient {
   public:
    Unconnected() {
      client_ = std::make_shared<mqtt::async_client>("tcp://127.0.0.1:1", "");
      mqtt2ros_["amr"].primitive = false;
    }
    void connect() { connected(""); }
  } client;

  EXPECT_NO_THROW(client.connect());
}


// state shared between the test and a callback that is held in progress; not
// a member of the client, so that it outlives the client's destruction
struct Latch {
  std::mutex mutex;
  std::condition_variable changed;
  bool entered = false;   ///< the callback is in progress
  bool released = false;  ///< the callback may finish
};


// client whose connected() callback stays in progress until released
class BlockingMqttClient : public MqttClient {

 public:
  explicit BlockingMqttClient(const std::shared_ptr<Latch>& latch)
    : latch_(latch) {
    client_ = std::make_shared<mqtt::async_client>("tcp://127.0.0.1:1", "");
    mqtt2ros_["amr"].primitive = true;
  }

  void connect() { connected(""); }

 protected:
  void subscribeMqttTopic(const std::string&, int) override {
    // own reference: this object's member is destroyed while waiting here
    std::shared_ptr<Latch> latch = latch_;
    std::unique_lock<std::mutex> lock(latch->mutex);
    latch->entered = true;
    latch->changed.notify_all();
    latch->changed.wait(lock, [&latch] { return latch->released; });
  }

 private:
  std::shared_ptr<Latch> latch_;
};


// The MQTT client delivers on its own thread until it is destroyed, which
// happens after the members its callbacks use are destroyed. The destructor
// therefore has to wait for a callback that is in progress.
TEST(Shutdown, destructorWaitsForCallbackInProgress) {

  auto latch = std::make_shared<Latch>();
  BlockingMqttClient* client = new BlockingMqttClient(latch);

  // MQTT client thread: a callback that is held in progress
  std::thread callback([client] { client->connect(); });
  bool entered = false;
  {
    std::unique_lock<std::mutex> lock(latch->mutex);
    entered = latch->changed.wait_for(lock, std::chrono::seconds(5),
                                      [&latch] { return latch->entered; });
  }
  EXPECT_TRUE(entered);

  // nodelet unload: destroys the client while the callback is in progress
  std::atomic<bool> destroyed{false};
  std::thread destroyer([client, &destroyed] {
    delete client;
    destroyed = true;
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  EXPECT_FALSE(destroyed) << "destroyed while a callback was in progress";

  // the callback finishes: destruction completes
  {
    std::lock_guard<std::mutex> lock(latch->mutex);
    latch->released = true;
  }
  latch->changed.notify_all();
  callback.join();
  destroyer.join();
  EXPECT_TRUE(destroyed);
}

}  // namespace mqtt_client


int main(int argc, char** argv) {

  testing::InitGoogleTest(&argc, argv);
  ros::init(argc, argv, "test_reconnect");
  ros::NodeHandle node_handle;  // keeps ROS running between tests
  return RUN_ALL_TESTS();
}
