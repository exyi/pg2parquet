use parquet::data_type::{ByteArray, ByteArrayType};
use pg_bigdecimal::{PgNumeric, BigDecimal, BigInt};
use bigdecimal::ToPrimitive;
use std::sync::OnceLock;

use crate::appenders::{ByteArrayColumnAppender, ColumnAppender, PreprocessAppender, PrimitiveParquetType, UnwrapOptionAppender, new_autoconv_generic_appender};
use crate::myfrom::MyFrom;
// Arrow export
use arrow::array::{ArrayRef, BinaryBuilder};
use arrow::datatypes::DataType as ArrowDataType;


fn decimal_converter(scale: i32, precision: u32) -> impl Fn(&BigDecimal) -> Option<BigInt> {
	let limit = OnceLock::new();
	move |d| {
		let dd = d.with_prec(precision as u64).with_scale(scale as i64);
		let (int, exp) = dd.into_bigint_and_exponent();
		debug_assert_eq!(exp, scale as i64);
		let limit = limit.get_or_init(|| BigInt::from(10u8).pow(precision));
		if int.magnitude() >= limit.magnitude() {
			eprintln!("Error converting decimal number {}, the value is replaced by NULL: does not fit DECIMAL({}, {})", d, precision, scale);
			return None;
		}
		Some(int)
	}
}

pub fn new_decimal_bytes_appender(precision: u32, scale: i32) -> impl ColumnAppender<PgNumeric> {
	let inner = ByteArrayColumnAppender::<Vec<u8>, _>::new(|v| &v);
	let convert = decimal_converter(scale, precision);
	PreprocessAppender::new(UnwrapOptionAppender::new(inner), move |value: &PgNumeric| {
		let int = convert(value.n.as_ref()?)?;
		Some(int.to_signed_bytes_be())
	})
}

pub fn new_decimal_int_appender<Int: TryFrom<BigInt> + Clone, TPq: PrimitiveParquetType>(precision: u32, scale: i32) -> impl ColumnAppender<PgNumeric>
	where Int::Error: std::fmt::Display,
		TPq::T: Clone + crate::appenders::RealMemorySize,
		TPq::T: MyFrom<Int>{
	debug_assert!(precision <= 18);
	let inner = UnwrapOptionAppender::new(new_autoconv_generic_appender::<Int, TPq>());
	let convert = decimal_converter(scale, precision);
	PreprocessAppender::new(inner, move |value: &PgNumeric| {
		let n = value.n.as_ref()?;
		let int = convert(n)?;
		int.try_into().map_err(|err| {
			eprintln!("Error converting decimal number {}, the value is replaced by NULL: {}", n, err)
		}).ok()
	})
}

impl MyFrom<PgNumeric> for f64 {
    fn my_from(t: PgNumeric) -> Self {
        match t.n {
			Some(n) => n.to_string().parse().unwrap(), // for some reason the to_f64 method works poorly (looses more precision)
			// Some(n) => n.to_f64().unwrap(),
			None => f64::NAN,
		}
    }
}
impl MyFrom<PgNumeric> for f32 {
    fn my_from(t: PgNumeric) -> Self {
        match t.n {
			Some(n) => n.to_string().parse().unwrap(),
			// Some(n) => n.to_f32().unwrap(),
			None => f32::NAN,
		}
    }
}
