#[macro_export]
macro_rules! election_info {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::info;
            info!("{}", format!($($arg)*).cyan().bold())
        }
    };
}

#[macro_export]
macro_rules! election_debug {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::debug;
            debug!("{}", format!($($arg)*).cyan())
        }
    };
}

#[macro_export]
macro_rules! leader_info {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::info;
            info!("{}", format!($($arg)*).green().bold())
        }
    };
}

#[macro_export]
macro_rules! leader_debug {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::debug;
            debug!("{}", format!($($arg)*).green())
        }
    };
}

#[macro_export]
macro_rules! fuel_info {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::info;
            info!("{}", format!($($arg)*).yellow())
        }
    };
}

#[macro_export]
macro_rules! fuel_debug {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::debug;
            debug!("{}", format!($($arg)*).yellow())
        }
    };
}

#[macro_export]
macro_rules! crash_info {
    ($($arg:tt)*) => {
        {
            use colored::Colorize;
            use log::info;
            info!("{}", format!($($arg)*).red().bold())
        }
    };
}
