use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use serde_json::{json, Map, Value};

use super::{object_full_name, page_query, scalar_type, UiRpc};
use crate::mapping;
use crate::proto::uc::v1::__buffa::view::FunctionParameterInputView;
use crate::proto::uc::v1::*;
use crate::upstream::path_segment;

#[protovalidate_buffa::connect_impl]
impl FunctionService for UiRpc {
    async fn list_functions(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListFunctionsRequest>,
    ) -> ServiceResult<ListFunctionsResponse> {
        let mut query = page_query(&request.page);
        query.extend([
            ("catalog_name", request.schema.catalog_name.to_string()),
            ("schema_name", request.schema.name.to_string()),
        ]);
        let value = self.upstream.get(&ctx, "/functions", query).await?;
        let functions = mapping::required_array(&value, "functions")?
            .iter()
            .map(mapping::function_summary)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListFunctionsResponse {
            functions,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn get_function(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetFunctionRequest>,
    ) -> ServiceResult<GetFunctionResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &format!(
                    "/functions/{}",
                    path_segment(&object_full_name(&request.function))
                ),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(GetFunctionResponse {
            function: mapping::function_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn create_function(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateFunctionRequest>,
    ) -> ServiceResult<CreateFunctionResponse> {
        let parameters = request
            .parameters
            .iter()
            .enumerate()
            .map(|(position, parameter)| parameter_value(position, parameter))
            .collect::<Result<Vec<_>, _>>()?;
        let return_type = scalar_type(request.return_type)?;
        let mut body = json!({
            "name": request.function.name,
            "catalog_name": request.function.catalog_name,
            "schema_name": request.function.schema_name,
            "input_params": { "parameters": parameters },
            "data_type": return_type.name,
            "full_data_type": return_type.text,
            "routine_body": "SQL",
            "routine_definition": request.routine_definition,
            "parameter_style": "S",
            "is_deterministic": true,
            "sql_data_access": "NO_SQL",
            "is_null_call": true,
            "security_type": "DEFINER",
            "specific_name": request.function.name,
        });
        if let Some(comment) = request.comment {
            body["comment"] = json!(comment);
        }
        let value = self
            .upstream
            .post(&ctx, "/functions", json!({ "function_info": body }))
            .await?;
        Ok(Response::new(CreateFunctionResponse {
            function: mapping::function_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn delete_function(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeleteFunctionRequest>,
    ) -> ServiceResult<DeleteFunctionResponse> {
        self.upstream
            .delete(
                &ctx,
                &format!(
                    "/functions/{}",
                    path_segment(&object_full_name(&request.function))
                ),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(DeleteFunctionResponse::default()))
    }
}

fn parameter_value(
    position: usize,
    parameter: &FunctionParameterInputView<'_>,
) -> Result<Value, ConnectError> {
    let data_type = scalar_type(parameter.type_name)?;
    let mut metadata = Map::new();
    if let Some(comment) = &parameter.comment {
        metadata.insert("comment".to_string(), json!(comment));
    }
    let type_json = json!({
        "name": parameter.name,
        "type": data_type.spark_json,
        "nullable": true,
        "metadata": metadata,
    })
    .to_string();
    Ok(json!({
        "name": parameter.name,
        "type_text": data_type.text,
        "type_json": type_json,
        "type_name": data_type.name,
        "position": position,
        "parameter_mode": "IN",
        "parameter_type": "PARAM",
        "comment": parameter.comment,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_value_emits_spark_struct_field() {
        let cases = [
            (
                ColumnTypeName::Int,
                None,
                "INT",
                "int",
                "integer",
                json!({}),
            ),
            (
                ColumnTypeName::String,
                Some("Display name"),
                "STRING",
                "string",
                "string",
                json!({ "comment": "Display name" }),
            ),
            (
                ColumnTypeName::String,
                Some(""),
                "STRING",
                "string",
                "string",
                json!({ "comment": "" }),
            ),
        ];

        for (position, (type_name, comment, uc_type, type_text, spark_type, metadata)) in
            cases.into_iter().enumerate()
        {
            let parameter = FunctionParameterInputView {
                name: "arg",
                type_name: type_name.into(),
                comment,
                ..Default::default()
            };
            let mut value = parameter_value(position, &parameter).unwrap();
            let type_json = value.as_object_mut().unwrap().remove("type_json").unwrap();
            let field: Value = serde_json::from_str(type_json.as_str().unwrap()).unwrap();

            assert_eq!(
                value,
                json!({
                    "name": "arg",
                    "type_text": type_text,
                    "type_name": uc_type,
                    "position": position,
                    "parameter_mode": "IN",
                    "parameter_type": "PARAM",
                    "comment": comment,
                })
            );
            assert_eq!(
                field,
                json!({
                    "name": "arg",
                    "type": spark_type,
                    "nullable": true,
                    "metadata": metadata,
                })
            );
        }
    }
}
