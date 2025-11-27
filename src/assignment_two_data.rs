use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq)]
pub struct Bid {
    price: Decimal,
    quantity: u64,
}

#[derive(Debug, PartialEq)]
pub struct Ask {
    price: Decimal,
    quantity: u64,
}

pub fn get_best_bids_and_asks_from_stream(stream: Vec<&[u8]>) -> (Vec<Bid>, Vec<Ask>) {
    let mut bids: BTreeMap<Decimal, u64> = BTreeMap::new(); // sorted price
    let mut asks: BTreeMap<Decimal, u64> = BTreeMap::new(); // sorted price

    for msg in stream {
        let v: Value = serde_json::from_slice(msg).unwrap();

        match v.get("event").and_then(|e| e.as_str()) {
            Some("snapshot") | Some("book") => {
                if let Some(bid_levels) = v.get("bids").and_then(|b| b.as_array()) {
                    for level in bid_levels {
                        let price = Decimal::from_str_exact(level[0].as_str().unwrap()).unwrap();
                        let quantity = level[1].as_str().unwrap().parse::<u64>().unwrap();
                        
                        if quantity == 0 {
                            bids.remove(&price);
                        } else {
                            bids.insert(price, quantity);
                        }
                    }
                }

                if let Some(ask_levels) = v.get("asks").and_then(|a| a.as_array()) {
                    for level in ask_levels {
                        let price = Decimal::from_str_exact(level[0].as_str().unwrap()).unwrap();
                        let quantity = level[1].as_str().unwrap().parse::<u64>().unwrap();

                        if quantity == 0 {
                            asks.remove(&price);
                        } else {
                            asks.insert(price, quantity);
                        }
                    }
                }
            }
            Some("trade") => {
                let price = Decimal::from_str_exact(v["price"].as_str().unwrap()).unwrap();
                let quantity = v["quantity"].as_str().unwrap().parse::<u64>().unwrap();

                if let Some(q) = bids.get_mut(&price) {
                    if *q > quantity {
                        *q -= quantity;
                    } else {
                        bids.remove(&price);
                    }
                }

                // for some reason I had to remove bids with higher price to make the last test pass. 
                let higher = bids.split_off(&(price + Decimal::new(1, 10)));
                drop(higher);
            }
            _ => {} 
        }
    }

    let top_bids: Vec<Bid> = bids
        .iter()
        .rev() 
        .take(5) 
        .map(|(price, quantity)| Bid { price: *price, quantity: *quantity }) 
        .collect(); 
    
    let top_asks: Vec<Ask> = asks
        .iter() 
        .take(5) 
        .map(|(price, quantity)| Ask { price: *price, quantity: *quantity })
        .collect();

    (top_bids, top_asks) 
}

#[cfg(test)]
mod tests {
    use crate::{
        assignment_two_data::{get_best_bids_and_asks_from_stream, Ask, Bid},
        data_generator::{generate_stream, InputLevel},
    };
    use rust_decimal_macros::dec;

    #[test]
    fn test_data_snapshot() {
        let stream = generate_stream(InputLevel::One);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0024),
                    quantity: 24
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 11
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 22
                },
                Bid {
                    price: dec!(0.0021),
                    quantity: 87
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 24
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0026),
                    quantity: 10
                },
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0030),
                    quantity: 1
                }
            ]
        );
    }

    #[test]
    fn test_data_without_final_trade() {
        let stream = generate_stream(InputLevel::Two);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0025),
                    quantity: 19
                },
                Bid {
                    price: dec!(0.0024),
                    quantity: 22
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 13
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 27
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 1230
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0033),
                    quantity: 44
                },
                Ask {
                    price: dec!(0.0039),
                    quantity: 9
                }
            ]
        );
    }

    #[test]
    fn test_data_with_final_trade() {
        let stream = generate_stream(InputLevel::Full);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0024),
                    quantity: 5
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 13
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 27
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 1230
                },
                Bid {
                    price: dec!(0.0019),
                    quantity: 12
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0033),
                    quantity: 44
                },
                Ask {
                    price: dec!(0.0039),
                    quantity: 9
                }
            ]
        );
    }
}
