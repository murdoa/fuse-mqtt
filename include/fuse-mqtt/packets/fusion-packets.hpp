#ifndef FUSE_MQTT_PACKETS_FUSION_PACKETS_HPP
#define FUSE_MQTT_PACKETS_FUSION_PACKETS_HPP

#include <boost/fusion/include/adapt_struct.hpp>

#include "../types.hpp"
#include "connect.hpp"
#include "ping.hpp"
#include "connack.hpp"

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::CONNECT, protocol_name, protocol_version, flags, keep_alive, 
                            client_id, will, username, password);

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::CONNECT::Will, topic, message);

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::FixedHeader, bitfield);


BOOST_FUSION_ADAPT_STRUCT(fusemqtt::PINGREQ);
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::PINGRESP);

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::CONNACK, session_present, return_code);


#endif