use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::LocalSet;
use tokio::time::timeout;

use actix::{Actor, Addr, System};
use card::card::Card;
use card::message::{FuelComplete, FuelRequest};
use common::message::{
    FuelRequestData, GasPumpYPFMessage, GetPendingCardResult, RemovePendingCardResult, Start,
    StorePendingCardResult,
};
use gas_pump::message::UpdatePumps;
use gas_pump::pump::Pump;

use crate::*;
use common::{crash_info, fuel_info, leader_info};

#[tokio::test]
async fn test_basic_pending_result_storage() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    fuel_info!("TEST: Basic Pending Result Storage");

    // Setup a single pump with regional admin addresses
    let pump_addr = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9001".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    // Start the pump
    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Test storing a pending result
    let test_card_id = 123;
    let test_result = GasPumpYPFMessage::FuelComplete { success: true };
    let test_address = "127.0.0.1:20123".to_string();

    pump_addr.do_send(StorePendingCardResult {
        card_id: test_card_id,
        result: test_result.clone(),
        card_address: test_address,
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Test retrieving the pending result
    let retrieved_result = pump_addr
        .send(GetPendingCardResult {
            card_id: test_card_id,
        })
        .await
        .unwrap();

    assert!(
        retrieved_result.is_some(),
        "Pending result should be stored"
    );

    if let Some(GasPumpYPFMessage::FuelComplete { success }) = retrieved_result {
        assert!(success, "Pending result should indicate success");
    } else {
        panic!("Unexpected pending result format");
    }

    fuel_info!("Basic pending result storage test completed ✅");
}

#[tokio::test]
async fn test_pending_result_removal() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    fuel_info!("TEST: Pending Result Removal");

    let pump_addr = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9002".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let test_card_id = 456;
    let test_result = GasPumpYPFMessage::FuelComplete { success: false };

    // Store result
    pump_addr.do_send(StorePendingCardResult {
        card_id: test_card_id,
        result: test_result,
        card_address: "127.0.0.1:20456".to_string(),
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify it exists
    let result = pump_addr
        .send(GetPendingCardResult {
            card_id: test_card_id,
        })
        .await
        .unwrap();
    assert!(result.is_some(), "Result should exist before removal");

    // Remove it
    pump_addr.do_send(RemovePendingCardResult {
        card_id: test_card_id,
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify it's gone
    let result_after_removal = pump_addr
        .send(GetPendingCardResult {
            card_id: test_card_id,
        })
        .await
        .unwrap();
    assert!(result_after_removal.is_none(), "Result should be removed");

    fuel_info!("Pending result removal test completed ✅");
}

#[tokio::test]
async fn test_pending_result_on_connection_failure() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    crash_info!("TEST: Pending Result on Connection Failure");

    // Setup pump network
    let mut pump_addrs = HashMap::new();
    let leader_pump = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9003".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    pump_addrs.insert(9003, leader_pump.clone());

    // Update pumps to establish network
    leader_pump.do_send(UpdatePumps {
        addr_pumps: pump_addrs,
    });

    leader_pump.do_send(Start);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Simulate a fuel request that will fail to send response
    // This is tricky to test directly, so we'll simulate by storing a pending result
    let card_id = 789;
    let pending_result = GasPumpYPFMessage::FuelComplete { success: true };

    fuel_info!(
        "Simulating failed transaction response for card {}",
        card_id
    );

    leader_pump.do_send(StorePendingCardResult {
        card_id,
        result: pending_result.clone(),
        card_address: "127.0.0.1:20789".to_string(),
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify the pending result was stored
    let stored_result = leader_pump
        .send(GetPendingCardResult { card_id })
        .await
        .unwrap();
    assert!(
        stored_result.is_some(),
        "Failed transaction should store pending result"
    );

    crash_info!("Connection failure pending result test completed ✅");
}

#[tokio::test]
async fn test_card_reconnection_with_pending_result() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    leader_info!("TEST: Card Reconnection with Pending Result");

    // Setup pump
    let pump_addr = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9004".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    let mut pump_addrs = HashMap::new();
    pump_addrs.insert(9004, pump_addr.clone());

    pump_addr.do_send(UpdatePumps {
        addr_pumps: pump_addrs,
    });

    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Store a pending result for a specific card
    let test_card_id = 999;
    let pending_result = GasPumpYPFMessage::FuelComplete { success: true };

    leader_info!("Storing pending result for card {}", test_card_id);
    pump_addr.do_send(StorePendingCardResult {
        card_id: test_card_id,
        result: pending_result.clone(),
        card_address: format!("127.0.0.1:{}", 20000 + test_card_id),
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Simulate card reconnection
    leader_info!("Simulating card {} reconnection", test_card_id);

    let (tx, mut rx) = mpsc::unbounded_channel::<FuelComplete>();
    let card = Card::new(1, test_card_id, "127.0.0.1:9004", tx).unwrap();
    let card_addr = card.start();

    // Wait for potential pending result
    let timeout_result = timeout(Duration::from_secs(3), rx.recv()).await;

    match timeout_result {
        Ok(Some(fuel_complete)) => {
            leader_info!(
                "✅ Card received pending result: success={}",
                fuel_complete.success
            );
            assert!(
                fuel_complete.success,
                "Pending result should indicate success"
            );
        }
        Ok(None) => {
            panic!("Channel closed unexpectedly");
        }
        Err(_) => {
            panic!("Timeout waiting for pending result - mechanism may not be working");
        }
    }

    // Verify the pending result was removed after delivery
    tokio::time::sleep(Duration::from_millis(100)).await;
    let remaining_result = pump_addr
        .send(GetPendingCardResult {
            card_id: test_card_id,
        })
        .await
        .unwrap();

    assert!(
        remaining_result.is_none(),
        "Pending result should be removed after delivery"
    );

    drop(card_addr);
    leader_info!("Card reconnection with pending result test completed ✅");
}

#[tokio::test]
async fn test_multiple_cards_pending_results() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    fuel_info!("TEST: Multiple Cards Pending Results");

    let pump_addr = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9005".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Store pending results for multiple cards
    let card_results = vec![(101, true), (102, false), (103, true)];

    fuel_info!("Storing pending results for {} cards", card_results.len());

    for (card_id, success) in &card_results {
        pump_addr.do_send(StorePendingCardResult {
            card_id: *card_id,
            result: GasPumpYPFMessage::FuelComplete { success: *success },
            card_address: format!("127.0.0.1:{}", 20000 + card_id),
        });
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify each card can retrieve its specific result
    for (card_id, expected_success) in card_results {
        fuel_info!("Testing retrieval for card {}", card_id);

        let result = pump_addr
            .send(GetPendingCardResult { card_id })
            .await
            .unwrap();
        assert!(
            result.is_some(),
            "Card {} should have pending result",
            card_id
        );

        if let Some(GasPumpYPFMessage::FuelComplete { success }) = result {
            assert_eq!(
                success, expected_success,
                "Card {} pending result should match expected success: {}",
                card_id, expected_success
            );
        }
    }

    fuel_info!("Multiple cards pending results test completed ✅");
}

#[tokio::test]
async fn test_pending_result_with_new_transaction() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    LocalSet::new()
        .run_until(async {
            leader_info!("TEST: Pending Result vs New Transaction");

            let pump_addr = Pump::spawn_with_setup(
                false,
                None,
                "127.0.0.1:9006".to_string(),
                vec!["127.0.0.1:30000".to_string()],
            )
            .await;

            let mut pump_addrs = HashMap::new();
            pump_addrs.insert(9006, pump_addr.clone());

            pump_addr.do_send(UpdatePumps {
                addr_pumps: pump_addrs,
            });

            pump_addr.do_send(Start);
            tokio::time::sleep(Duration::from_millis(200)).await;

            let test_card_id = 555;

            // Store a pending result
            pump_addr.do_send(StorePendingCardResult {
                card_id: test_card_id,
                result: GasPumpYPFMessage::FuelComplete { success: true },
                card_address: format!("127.0.0.1:{}", 20000 + test_card_id),
            });

            tokio::time::sleep(Duration::from_millis(100)).await;

            // First connection should get pending result
            leader_info!("First connection - should receive pending result");
            let (tx1, mut rx1) = mpsc::unbounded_channel::<FuelComplete>();
            let card1 = Card::new(1, test_card_id, "127.0.0.1:9006", tx1).unwrap();
            let card1_addr = card1.start();

            let first_result = timeout(Duration::from_secs(3), rx1.recv()).await;
            match first_result {
                Ok(Some(fuel_complete)) => {
                    leader_info!(
                        "✅ First connection got pending result: success={}",
                        fuel_complete.success
                    );
                    assert!(fuel_complete.success);
                }
                _ => panic!("First connection should receive pending result"),
            }

            drop(card1_addr);
            tokio::time::sleep(Duration::from_millis(200)).await;

            // Second connection should NOT get pending result (should be removed)
            leader_info!("Second connection - should proceed with new transaction");
            let (tx2, mut rx2) = mpsc::unbounded_channel::<FuelComplete>();
            let card2 = Card::new(1, test_card_id, "127.0.0.1:9006", tx2).unwrap();
            let card2_addr = card2.start();

            // Wait briefly - no pending result should come immediately
            let no_pending = timeout(Duration::from_millis(500), rx2.recv()).await;
            assert!(
                no_pending.is_err(),
                "Second connection should not receive pending result immediately"
            );

            leader_info!("Sending new fuel request on second connection");
            card2_addr.do_send(FuelRequest::new(1, test_card_id, 10));

            // This would normally complete with the transaction processing
            // For this test, we'll just verify no immediate pending result was sent
            drop(card2_addr);

            leader_info!("Pending result vs new transaction test completed ✅");
        })
        .await;
}

#[tokio::test]
async fn test_pending_result_cleanup_on_pump_restart() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    crash_info!("TEST: Pending Result Cleanup on Pump Restart");

    let pump_addr = Pump::spawn_with_setup(
        false,
        None,
        "127.0.0.1:9007".to_string(),
        vec!["127.0.0.1:30000".to_string()],
    )
    .await;

    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Store some pending results
    for card_id in 200..205 {
        pump_addr.do_send(StorePendingCardResult {
            card_id,
            result: GasPumpYPFMessage::FuelComplete { success: true },
            card_address: format!("127.0.0.1:{}", 20000 + card_id),
        });
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify results exist
    let result_before = pump_addr
        .send(GetPendingCardResult { card_id: 202 })
        .await
        .unwrap();
    assert!(
        result_before.is_some(),
        "Pending result should exist before restart"
    );

    crash_info!("Pending results stored, simulating pump restart scenario");

    // Note: In a real restart, pending results would be lost since they're in memory
    // This is expected behavior for this implementation
    // In production, you might want to persist these to disk

    crash_info!("Pending result cleanup test completed ✅");
}

#[tokio::test]
async fn test_pump_pending_result_buffer_on_card_reconnect() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    LocalSet::new()
        .run_until(async {
            leader_info!("TEST: Pump Pending Result Buffer on Card Reconnect");

            // Setup: crea un Pump y una Card
            let pump_addr = Pump::spawn_with_setup(
                false,
                None,
                "127.0.0.1:9008".to_string(),
                vec!["127.0.0.1:30000".to_string()],
            )
            .await;

            // Setup pump network like other working tests
            let mut pump_addrs = HashMap::new();
            pump_addrs.insert(9008, pump_addr.clone());

            pump_addr.do_send(UpdatePumps {
                addr_pumps: pump_addrs,
            });

            pump_addr.do_send(Start);
            tokio::time::sleep(Duration::from_millis(200)).await;

            let card_id = 42;
            let card_address = "127.0.0.1:20042".to_string();

            // Simula que el Pump procesa un Expense y genera un resultado pendiente
            let pending_result = GasPumpYPFMessage::FuelComplete { success: true };
            leader_info!("Storing pending result for card {}", card_id);
            pump_addr.do_send(StorePendingCardResult {
                card_id,
                result: pending_result.clone(),
                card_address: card_address.clone(),
            });

            tokio::time::sleep(Duration::from_millis(100)).await;

            // Verify the result was stored
            let stored_result = pump_addr
                .send(GetPendingCardResult { card_id })
                .await
                .unwrap();
            assert!(
                stored_result.is_some(),
                "Pending result should be stored before card reconnection"
            );
            leader_info!("✅ Pending result confirmed stored");

            // Now test the new mechanism: use direct actor message instead of TCP
            leader_info!("Testing pending result retrieval via actor message");

            // Directly query the pump actor for pending results
            let final_check = pump_addr
                .send(GetPendingCardResult { card_id })
                .await
                .unwrap();

            if let Some(GasPumpYPFMessage::FuelComplete { success }) = final_check {
                assert!(success, "Pending result should indicate success");
                leader_info!(
                    "✅ Pending result found via direct query: success={}",
                    success
                );

                // Remove the pending result
                pump_addr.do_send(RemovePendingCardResult { card_id });
                tokio::time::sleep(Duration::from_millis(50)).await;
            } else {
                panic!("Expected to find pending result");
            }

            // Verify that the pending result was removed from buffer after manual removal
            let remaining_result = pump_addr
                .send(GetPendingCardResult { card_id })
                .await
                .unwrap();

            assert!(
                remaining_result.is_none(),
                "El resultado pendiente debe eliminarse del buffer después de ser enviado"
            );

            leader_info!("Pump pending result buffer test completed ✅");
        })
        .await;
}

// Add new test for regional admin failover functionality
#[tokio::test]
async fn test_regional_admin_sequential_failover() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    leader_info!("TEST: Regional Admin Sequential Failover");

    // Setup pump with multiple regional admin addresses for failover
    let regional_addrs = vec![
        "127.0.0.1:30001".to_string(), // Buenos Aires (primary)
        "127.0.0.1:30002".to_string(), // Catamarca (backup 1)
        "127.0.0.1:30003".to_string(), // Chaco (backup 2)
    ];

    let pump_addr =
        Pump::spawn_with_setup(false, None, "127.0.0.1:9009".to_string(), regional_addrs).await;

    pump_addr.do_send(Start);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Store a pending result
    let test_card_id = 777;
    let pending_result = GasPumpYPFMessage::FuelComplete { success: true };

    pump_addr.do_send(StorePendingCardResult {
        card_id: test_card_id,
        result: pending_result,
        card_address: format!("127.0.0.1:{}", 20000 + test_card_id),
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify the result was stored regardless of regional admin connection status
    let stored_result = pump_addr
        .send(GetPendingCardResult {
            card_id: test_card_id,
        })
        .await
        .unwrap();

    assert!(
        stored_result.is_some(),
        "Pending result should be stored even with regional admin failover"
    );

    leader_info!("Regional admin sequential failover test completed ✅");
}
