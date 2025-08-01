use anyhow::{Result};
use futures::StreamExt;
use libp2p::{identity, noise, ping, swarm::{NetworkBehaviour}, tcp, yamux, SwarmBuilder};
use std::time::Duration;

#[derive(NetworkBehaviour)]
struct Behaviour {
    ping: ping::Behaviour,
}

#[tokio::main]
async fn main() -> Result<()> {

    println!("Starting Universal Connectivity Application...");

    let local_key = identity::Keypair::generate_ed25519();
    let local_peer_id = local_key.public().to_peer_id();

    println!("Local peer id: {local_peer_id}"); 

    let mut swarm = SwarmBuilder::with_existing_identity(local_key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| Behaviour { ping: ping::Behaviour::default() })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();  

    loop{
        tokio::select! {
            Some(event) = swarm.next() => match event {
                // Handle events here in the future
                _ => {}
                
            }
        }
    }
}