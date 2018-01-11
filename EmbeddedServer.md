# Embedding a Choria Server into another Go application

One of, if not the very first, the desires with MCollective has been to make an embeddable Ruby server into other Ruby apps where one could perform admin tasks and adjust their run time behaviour.  This never materialised in Ruby mainly due to shifting goals but also to a large extend the nature of the Ruby runtime.

With the Go based Choria Server embedding is viable, this article explores this feature.

## Why?

### Server process live-administration
A good example of the problem embedding solves is in the [stream-replicator](https://github.com/choria-io/stream-replicator) project, when deployed in a large network one will end up with very many of these things running.

Lets assume they mostly replicate upwards to a central point, maintenance, debugging or just basic survival of the central might demand run time changes to the replicators such as adjusting intervals or pausing/resuming message replication.

Lets assume we have 50 of these Stream Replicators spread across 30 data centres, just knowing where they are, their management ports for interaction via REST etc can be a real bourdon.

But these are exactly problems that the discovery model solve - all the replicators in `DC1`, all the replicators for topic `cmdb` and so forth - and the Choria model have strong security, auditing and authorization as a first class feature.

So for the Stream Replicator I plan to embed a Choria server.  When enabled it will connect to a specific Choria Broker cluster and live inside a dedicated sub-collective.  There it will expose discovery data to let people identify them and it will have at least actions to pause and resume its processing of messages.

## Custom life-cycles and embedded needs like IoT

Another area where this can be very useful is in the IoT world or truly custom automation systems.  Imagine I have many RaspberryPI with sensors spread over a large area in many locations and I want to gather those metrics as a stream and on an ad-hoc basis.

One might want a data source that publishes metrics regularly into the middleware and a interactive/API based method for on-demand querying of a specific device.  One can also have general device life cycle management steps like joining a AWS IoT network or provisioning API keys and SSL certs.

This is all functions the agent system in Choria would be well suited for.  The initial provisioning is also catered for by the provisioning feature that can be enabled in custom builds of Choria.  Provisioning allows your device to join a special collective exposing just a basic agent capable of managing the configuration of the service and then reload it into it's final setup.

Together these features create the ability to construct a flexible, scalable, distributed IoT network that's secure and fit for ones specific needs.

A small project that embeds Choria in this manner is my example [choriapi](https://github.com/ripienaar/choriapi) project, it does not yet use the provisioning features though.