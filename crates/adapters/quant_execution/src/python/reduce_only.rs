//! Python (`PyO3`) bindings for [`ReduceOnlyVerificationContext`].

use std::str::FromStr;

use nautilus_core::python::to_pyvalue_err;
use pyo3::prelude::*;
use rust_decimal::Decimal;

use crate::models::ReduceOnlyVerificationContext;

pub(super) fn parse_dec(raw: &str, field_name: &str) -> PyResult<Decimal> {
    Decimal::from_str(raw.trim())
        .map_err(|e| to_pyvalue_err(format!("Invalid decimal for '{field_name}' ('{raw}'): {e}")))
}

pub(super) fn parse_opt_dec(raw: Option<&str>, field_name: &str) -> PyResult<Option<Decimal>> {
    match raw {
        Some(s) if !s.trim().is_empty() => Ok(Some(parse_dec(s, field_name)?)),
        _ => Ok(None),
    }
}

#[pymethods]
impl ReduceOnlyVerificationContext {
    #[new]
    #[pyo3(signature = (open_position_qty, reserved_same_side_qty = "0", batch_exclusion_group = None))]
    fn py_new(
        open_position_qty: &str,
        reserved_same_side_qty: &str,
        batch_exclusion_group: Option<String>,
    ) -> PyResult<Self> {
        let open_position_qty = parse_dec(open_position_qty, "open_position_qty")?;
        let reserved_same_side_qty = parse_dec(reserved_same_side_qty, "reserved_same_side_qty")?;
        if open_position_qty < Decimal::ZERO {
            return Err(to_pyvalue_err("open_position_qty must be >= 0"));
        }
        if reserved_same_side_qty < Decimal::ZERO {
            return Err(to_pyvalue_err("reserved_same_side_qty must be >= 0"));
        }
        Ok(Self {
            open_position_qty,
            reserved_same_side_qty,
            batch_exclusion_group,
        })
    }

    #[getter]
    fn open_position_qty(&self) -> String {
        self.open_position_qty.to_string()
    }

    #[getter]
    fn reserved_same_side_qty(&self) -> String {
        self.reserved_same_side_qty.to_string()
    }

    #[getter]
    fn batch_exclusion_group(&self) -> Option<String> {
        self.batch_exclusion_group.clone()
    }
}
