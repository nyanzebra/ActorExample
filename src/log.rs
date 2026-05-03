// `ool` or Ok or Log
#[macro_export]
macro_rules! ool {
    ($result:expr, $level:ident, $return_expr:expr) => {
        match $result {
            Ok(val) => val,
            Err(e) => {
                log::$level!("{}", e);
                return $return_expr;
            }
        }
    };
}

#[macro_export]
macro_rules! oolt {
    ($result:expr, $return_expr:expr) => {
        crate::ool!($result, trace, $return_expr)
    };
}

#[macro_export]
macro_rules! oold {
    ($result:expr, $return_expr:expr) => {
        crate::ool!($result, debug, $return_expr)
    };
}

#[macro_export]
macro_rules! ooli {
    ($result:expr, $return_expr:expr) => {
        crate::ool!($result, info, $return_expr)
    };
}

#[macro_export]
macro_rules! oolw {
    ($result:expr, $return_expr:expr) => {
        crate::ool!($result, warn, $return_expr)
    };
}

#[macro_export]
macro_rules! oole {
    ($result:expr, $return_expr:expr) => {
        crate::ool!($result, error, $return_expr)
    };
}
