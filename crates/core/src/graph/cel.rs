use std::{collections::HashMap, sync::LazyLock};

use cel_core::{
    Ast,
    CelType::{self},
    CompileError, Env, MapActivation, Program, Value,
};

static ENV: LazyLock<Env> = LazyLock::new(|| {
    Env::with_standard_library().with_variable(
        "annotations",
        CelType::map(CelType::String, CelType::String),
    )
});

pub(super) fn compile_annotation(expression: &str) -> Result<Ast, CompileError> {
    ENV.compile(expression)
}

pub struct Expr(Program, Option<CelType>);

impl Expr {
    pub fn compile(expr: &str) -> Result<Option<Self>, CompileError> {
        let expr = expr.trim();
        if expr.is_empty() {
            return Ok(None);
        }

        let ast = compile_annotation(expr)?;
        Ok(Some(Self(ENV.program(&ast)?, ast.result_type().cloned())))
    }

    pub fn matches(&self, annotations: &HashMap<String, String>) -> bool {
        let mut activation = MapActivation::new();
        activation.insert(
            "annotations",
            Value::map(
                annotations
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            ),
        );

        match self.1 {
            Some(CelType::Bool) => matches!(self.0.eval(&activation), Value::Bool(true)),
            Some(CelType::Int | CelType::UInt | CelType::Double) => {
                let value = self.0.eval(&activation);
                match value {
                    Value::Int(v) => v > 0,
                    Value::UInt(v) => v > 0,
                    Value::Double(v) => v > 0.0,
                    _ => false,
                }
            }
            Some(_) => false,
            None => true,
        }
    }
}
