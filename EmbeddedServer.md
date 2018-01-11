# Embedding a Choria Server into another Go application

One of, if not the very first, the desires with MCollective has been to make an embeddable Ruby server into other Ruby apps where one could perform admin tasks and adjust their run time behaviour.  This never materialised in Ruby mainly due to shifting goals but also to a large extend the nature of the Ruby runtime.

With the Go based Choria Server embedding is viable, this article explores this feature.

TODO:

  * Show provisioning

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

# Example

I will walk through creating a small custom binary that embeds a Choria server while performing some work in a loop.

The example will publish data about it's internals regularly to the network secured using the Choria protocol so it's tamper proof and you can verify the publisher really did publish it.

You will be able to receive this data using a Choria Broker and using it's Protocol Adapters republish that data into a NATS Streaming Server topic where you can process the data using Stream Processing tools.

You will be able to interact with it - stop and resume processing - via a circuit breaker using `mco rpc circuit_breaker switch` CLI.

It'll be discoverable and you can have custom facts about the specific instance to help you find them in the group of similar running instances of this.

It will run in a custom sub-collective where you can put all these same processes if you wish.

## Embedding a server

Let's look at doing the basic server embedding, starting, stopping etc.  Right now there will be no custom agents, discovery, facts etc. those will follow later

You'd perhaps have your own configuration file or CLI options, but lets assume there's no Choria compatible configuration, we have to make a config and instance of the server.

This program we are embedding into will do some processing of some form, here's a little placeholder function to show it doing regular work, it checks the `suspendProcessing` variable as a circuit breaker:

```go
import (
  "github.com/choria-io/go-choria/build"
  "github.com/choria-io/go-choria/choria"
  "github.com/choria-io/go-choria/server"
)

var cserver *server.Instance
var cfg *choria.Config
var fw *choria.Framework

// flag the agent manages and other parts should check
var suspendProcessing = false

// place holder for a loop you wish to do your work in, this has a basic
// circuit breaker that we will later manage at run time using a Choria agent
func doWork(ctx context.Context, wg *sync.Waitgroup) {
  defer wg.Done()

  for {
    select {
      <-time.Tick(time.Duration(60) * time.Second):
        if !suspendProcessing {
          // do stuff
        }
      case <-ctx.Done():
        return
    }
  }
}
```

Here's the function that creates a Choria configuration and prepare an instance of the Choria Server

```go
// configures and sets up a Choria server instance
func setupChoria() (*server.Instance, error) {
  cfg, err := choria.NewConfig("/dev/null")
  // check err

  cfg.Choria.MiddlewareHosts = []string{"choria1.example.net:4222", "choria2.example.net:4222"}

  // how often to publish data
  cfg.Choria.Interval = 60
  cfg.Loglevel = "info"
  cfg.MainCollective = "acme"
  cfg.KnownCollective = []string{"acme"}

  fw, err = choria.NewWithConfig(cfg)
  // check err

  return server.NewInstance(fw)  
}
```

Next we'll want to create a method to run the server, this will start it up, do initial connection, start the core agents and get ready to process requests.

The server uses contexts and waitgroups to handle a orderly shutdown:

```go
func runChoria(ctx context.Context, wg *sync.Waitgroup) {
  cserver, err = setupChoria()
  //check err

  // starts the server, initial connects will also be interrupted by the context etc
  wg.Add(1)
  cserver.Run(ctx, wg)
}

func main() {
  ctx, cancel := context.WithCancel(context.Background())
  wg := &sync.WaitGroup{}

  sigs := make(chan os.Signal, 1)
  signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

  wg.Add(1)
  go runChoria(ctx, wg)

  wg.Add(1)
  go doWork(ctx, wg)

  for {
    select {
      case sig := <-sigs:
        fmt.Printf("Shutting down on %s", sig)
	cancel()
      case <-ctx.Done():
        // waits for choria to cleanly shut down
	wg.Wait()
	cancel()
	return
    }
  }
}
```

## Exposing facts

You have the basic server up and running, lets look at adding some facts so discovery can work.  We'll do this in a package called `facts`.  Since Choria only allows reading facts from a file we'll setup a temp file and write into that regularly.

I am leaving out the detail of what goes in the facts, the structure just needs to be something that can be used by `json.Marshal`

```go
package facts

// imports not shown

var f *os.File

type Factdata struct {
   // whatever you like
}

func Expose(ctx context.Context, wg *sync.WaitGroup, cfg *choria.Config) {
  defer wg.Done()

  f, err := ioutil.Tempfile("", "acmefacts")
  // check err
  defer os.Remove(f.Name())
  
  // we will do atomic write to this file via renames, so not directly to it
  f.Close()

  // discovery will find this file now and report on its contents as json format
  cfg.FactSourceFile = f.Name()

  for {
    select {
      <-time.Tick(time.Duration(60) * time.Second):
        write()
      case <-ctx.Done():
        return
    }
  }
}

// Returns current set of Factdata
func Data() Factdata {
  return Factdata{ // whatever you like }
}

func write() {
  tf, err := iotutil.Tempfile("", "")
  // check err
  defer os.Remove(tf.Name())

  tf.Close()

  j, err := json.Marshal(Data())
  // check err

  err = ioutil.WriteFile(tf.Name(), j, 0644)
  // check err

  err = os.Rename(tf.Name(), f.Name())
  // check err
}
```

With this package we need to make a small change to our earlier `runChoria()` function:

```go
func runChoria(ctx context.Context, wg *sync.Waitgroup) {
  cserver, err = setupChoria()
  //check err

  // start publishing facts to a temp file
  wg.Add(1)
  go facts.Expose(ctx, wg, cfg)

  // starts the server, initial connects will also be interrupted by the context etc
  wg.Add(1)
  cserver.Run(ctx, wg)
}
```

## Create an agent

We can create a custom agent so users can interact with us from the outside, here I'll just have one that flips a flag for some kind of circuit breaker for example.

```go
// flag the agent manages and other parts should check
var suspendProcessing = false

// reply structure for the RPC agent
type switchReply struct {
  Message string `json:"message"`
  State   bool `json:"state"`
}

func registerAgent(ctx context.Context) error {
  // mcollective like metadata
  m := &agents.Metadata{
    Name:        "circuit_breaker",
    Description: "Circuit Breaker",
    Author:      "R.I.Pienaar <rip@devco.net>",
    Version:     "0.0.1",
    License:     "Apache-2.0",
    Timeout:     1,
    URL:         "http://choria.io",
  }

  agent := mcorpc.New("circuit_breaker", metadata, fw, logrus.WithFields(logrus.Fields{"agent": "circuit_breaker"}))

  err := agent.RegisterAction("switch", switchAction)
  // check err

  // adds the agent to the running instance of the server
  // this has to happen after its initial connect
  return cserver.RegisterAgent(ctx, "circuit_breaker", agent)
}

func switchAction(req *mcorpc.Request, reply *mcorpc.Reply, agent *mcorpc.Agent, conn choria.ConnectorInfo) {
  suspendProcessing = !suspendProcessing

  agent.Log.Infof("Switches the circuit breaker, suspendProcessing = %t", suspendProcessing)

  reply.Data = &switchReply{"Switched the circuit breaker", suspendProcessing}
}
```

This is the most super basic agent, lets modify `runChoria()` again to register this:

```go
func runChoria(ctx context.Context, wg *sync.Waitgroup) {
  defer wg.Done()

  cserver, err = setupChoria()
  //check err

  // start publishing facts to a temp file
  wg.Add(1)
  go facts.Expose(ctx, wg, cfg)

  // starts the server, initial connects will also be interrupted by the context etc
  wg.Add(1)
  cserver.Run(ctx, wg)

  // register agent this has to happen only after the server instance is up and running
  // and had its initial connect done
  err = registerAgent(ctx)
  // check err
}
```

## Publish internal data regularly

Finally we can utilise registration to publish internals of our process regularly, metrics or facts, whatever I'll leave the detail of what is being published out.

The published messages will be wrapped in Choria protocol bits - signed, tamper proof, authentication assured by certname and so forth.  

It goes to `acme.data` on the middleware and you can use a Choria Adapter to publish that into NATS Stream for processing using Stream Processing semantics.

```go
type registration struct {}

func (r *registration) StartRegistration(ctx context.Context, wg *sync.WaitGroup, interval int, output chan *data.RegistrationItem) {
  defer wg.Done()
  
  for {
    select {
      <-time.Tick(time.Duration(interval) * time.Second):
        r.publish(output)
      case <-ctx.Done():
        return
    }
  }
}

func (r *registration) publish(output chan *data.RegistrationItem) {
  // jdat here is a variable with JSON data that you wish to publish, not shown how to make that
  // its up to your code and needs, just make a struct and marshal it
  jdat := `{"hello":"world"}`
  
  item := &data.RegistrationItem{
    Data:        &j,
    Destination: "acme.data",
  }

  output <- item
}
```

Again we modify the `runChoria()` to register this:

```go
func runChoria(ctx context.Context, wg *sync.Waitgroup) {
  defer wg.Done()

  cserver, err = setupChoria()
  //check err

  // start publishing facts to a temp file
  wg.Add(1)
  go facts.Expose(ctx, wg, cfg)

  // starts the server, initial connects will also be interrupted by the context etc
  wg.Add(1)
  cserver.Run(ctx, wg)

  // register agent this has to happen only after the server instance is up and running
  // and had its initial connect done
  err = registerAgent(ctx)
  // check err

  // register our registration provider, has to be done after Run()
  cserver.RegisterRegistrationProvider(ctx, wg, &registration{})
}
```

# Conclusion
The outcome is a custom binary that performs the work you intend to do - and this is optional you could just use this mechanism to create an entirely custom Choria Server.

The server has a custom agent compiled into it, custom registration and facts and can be fully interacted with from the outside using the traditional ruby Choria.

You'll have to make a DDL file for the ruby side to speak to it, I did not show that, but with that in place you could do `mco rpc circuit_breaker switch --target acme` and it will suspend or resume processing of your worker loop.