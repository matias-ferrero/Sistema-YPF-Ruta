use std::collections::HashMap;
use std::convert::TryInto;
use std::mem::size_of;
use std::net::UdpSocket;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Condvar, Mutex};

use std::thread;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(1);

fn id_to_ctrladdr(id: usize) -> String {
    // id here is interpreted as a raw port number (e.g. 9000)
    format!("127.0.0.1:{}", id as u16)
}

pub struct LeaderElection {
    id: usize,
    socket: UdpSocket,
    leader_id: Arc<(Mutex<Option<usize>>, Condvar)>,
    got_ok: Arc<(Mutex<bool>, Condvar)>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    peers: Vec<u32>,
    pumps: HashMap<String, bool>, // puerto, activo
    leader_notify: Option<Sender<LeaderEvent>>,
}

/// Events emitted by the election engine to the owner component
#[derive(Debug, Clone)]
pub enum LeaderEvent {
    Election(usize),    // election started by given id
    Coordinator(usize), // coordinator elected with given id
}

impl LeaderElection {
    pub fn new(
        local_addr: &str,
        pumps: HashMap<String, bool>,
        leader_notify: Option<Sender<LeaderEvent>>,
    ) -> LeaderElection {
        // Build sorted list of port numbers from the pumps map keys
        let mut ports: Vec<u32> = pumps.keys().filter_map(|k| k.parse::<u32>().ok()).collect();
        ports.sort_unstable();

        // Parse local port from provided address string
        let local_port = local_addr
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(0);

        // Use the TCP port itself as the election id (so higher TCP port -> higher id)
        let id = local_port as usize;

        let mut ret = LeaderElection {
            id,
            socket: UdpSocket::bind(id_to_ctrladdr(id)).unwrap(),
            leader_id: Arc::new((Mutex::new(Some(id)), Condvar::new())),
            got_ok: Arc::new((Mutex::new(false), Condvar::new())),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            peers: ports,
            pumps,
            leader_notify,
        };

        let mut clone = ret.clone();
        thread::spawn(move || clone.receiver());

        ret.find_new();
        ret
    }

    pub fn am_i_leader(&self) -> bool {
        self.get_leader_id() == self.id
    }

    pub fn get_leader_id(&self) -> usize {
        self.leader_id
            .1
            .wait_while(self.leader_id.0.lock().unwrap(), |leader_id| {
                leader_id.is_none()
            })
            .unwrap()
            .unwrap()
    }

    fn find_new(&mut self) {
        if *self.stop.0.lock().unwrap() {
            return;
        }
        if self.leader_id.0.lock().unwrap().is_none() {
            // ya esta buscando lider
            return;
        }
        println!("[{}] buscando lider", self.id);
        *self.got_ok.0.lock().unwrap() = false;
        *self.leader_id.0.lock().unwrap() = None;
        self.send_election();
        let got_ok =
            self.got_ok
                .1
                .wait_timeout_while(self.got_ok.0.lock().unwrap(), TIMEOUT, |got_it| !*got_it);
        if !*got_ok.unwrap().0 {
            self.make_me_leader()
        } else {
            self.leader_id
                .1
                .wait_while(self.leader_id.0.lock().unwrap(), |leader_id| {
                    leader_id.is_none()
                });
        }
    }

    fn id_to_msg(&self, header: u8) -> Vec<u8> {
        let mut msg = vec![header];
        msg.extend_from_slice(&self.id.to_le_bytes());
        msg
    }

    fn send_election(&self) {
        // P envía el mensaje ELECTION a todos los procesos que tengan número mayor
        let msg = self.id_to_msg(b'E');
        // notify owner that an election was started by this id
        if let Some(sender) = &self.leader_notify {
            let _ = sender.send(LeaderEvent::Election(self.id));
        }
        for &peer_port in &self.peers {
            let peer_id = peer_port as usize;
            if peer_id > self.id {
                self.socket
                    .send_to(&msg, id_to_ctrladdr(peer_id))
                    .unwrap_or_default();
            }
        }
    }

    fn make_me_leader(&self) {
        // El nuevo coordinador se anuncia con un mensaje COORDINATOR
        println!("[{}] me anuncio como lider", self.id);
        let msg = self.id_to_msg(b'C');
        for &peer_port in &self.peers {
            let peer_id = peer_port as usize;
            if peer_id != self.id {
                self.socket
                    .send_to(&msg, id_to_ctrladdr(peer_id))
                    .unwrap_or_default();
            }
        }
        *self.leader_id.0.lock().unwrap() = Some(self.id);
        self.leader_id.1.notify_all();
        if let Some(sender) = &self.leader_notify {
            let _ = sender.send(LeaderEvent::Coordinator(self.id));
        }
    }

    fn receiver(&mut self) {
        while !*self.stop.0.lock().unwrap() {
            let mut buf = [0; size_of::<usize>() + 1];
            let (_size, _from) = self.socket.recv_from(&mut buf).unwrap();
            let id_from = usize::from_le_bytes(buf[1..].try_into().unwrap());
            if *self.stop.0.lock().unwrap() {
                break;
            }
            match &buf[0] {
                b'O' => {
                    println!("[{}] recibí OK de {}", self.id, id_from);
                    *self.got_ok.0.lock().unwrap() = true;
                    self.got_ok.1.notify_all();
                }
                b'E' => {
                    println!("[{}] recibí Election de {}", self.id, id_from);
                    if id_from < self.id {
                        self.socket
                            .send_to(&self.id_to_msg(b'O'), id_to_ctrladdr(id_from))
                            .unwrap();
                        let mut me = self.clone();
                        thread::spawn(move || me.find_new());
                    }
                }
                b'C' => {
                    println!("[{}] recibí nuevo coordinador {}", self.id, id_from);
                    *self.leader_id.0.lock().unwrap() = Some(id_from);
                    self.leader_id.1.notify_all();
                    if let Some(sender) = &self.leader_notify {
                        let _ = sender.send(LeaderEvent::Coordinator(id_from));
                    }
                }
                _ => {
                    println!("[{}] ??? {}", self.id, id_from);
                }
            }
        }
        *self.stop.0.lock().unwrap() = false;
        self.stop.1.notify_all();
    }

    fn stop(&mut self) {
        *self.stop.0.lock().unwrap() = true;
        self.stop
            .1
            .wait_while(self.stop.0.lock().unwrap(), |should_stop| *should_stop);
    }

    /// Trigger a new election asynchronously (spawn a thread that runs find_new()).
    pub fn trigger_election(&self) {
        let mut me = self.clone();
        thread::spawn(move || me.find_new());
    }

    /// Update the membership map (pumps) and, if the compact election id
    /// changes, rebind the control socket accordingly. After updating, the
    /// method triggers a new election.
    pub fn update_members(&mut self, local_addr: &str, pumps: HashMap<String, bool>) {
        // compute new ordered ports and new id
        let mut ports: Vec<u32> = pumps.keys().filter_map(|k| k.parse::<u32>().ok()).collect();
        ports.sort_unstable();
        let local_port_opt = local_addr
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok());
        let new_id = if let Some(local_port) = local_port_opt {
            local_port as usize
        } else {
            0
        };

        if new_id != self.id {
            // rebind socket to new control port (use raw port)
            self.socket = UdpSocket::bind(id_to_ctrladdr(new_id)).unwrap();
            self.id = new_id;
        }
        self.peers = ports;
        self.pumps = pumps;

        // trigger an election after membership change
        let mut me = self.clone();
        thread::spawn(move || me.find_new());
    }

    fn clone(&self) -> LeaderElection {
        LeaderElection {
            id: self.id,
            socket: self.socket.try_clone().unwrap(),
            leader_id: self.leader_id.clone(),
            got_ok: self.got_ok.clone(),
            stop: self.stop.clone(),
            peers: self.peers.clone(),
            pumps: self.pumps.clone(),
            leader_notify: self.leader_notify.clone(),
        }
    }
}
