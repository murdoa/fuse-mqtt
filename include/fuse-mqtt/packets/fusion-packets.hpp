#ifndef FUSE_MQTT_PACKETS_FUSION_PACKETS_HPP
#define FUSE_MQTT_PACKETS_FUSION_PACKETS_HPP

#include <boost/fusion/include/adapt_struct.hpp>

#include "../types.hpp"
#include "connect.hpp"
#include "simple.hpp"
#include "publish.hpp"

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::CONNECT, protocol_name, protocol_version, flags, keep_alive, 
                            client_id, will, username, password)

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::CONNECT::Will, topic, message)

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::FixedHeader, bitfield)


BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PINGREQ)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PINGRESP)

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::CONNACK, session_present, return_code)


BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBLISH_QOS_0, topicName, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBLISH_QOS_1, topicName, packetIdentifier, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBLISH_QOS_2, topicName, packetIdentifier, payload)

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBACK, packetIdentifier)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBREC, packetIdentifier)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBREL, packetIdentifier)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::packets::PUBCOMP, packetIdentifier)


#endif