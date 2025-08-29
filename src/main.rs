use axum::response::IntoResponse;
use axum::{
    body::Body,
    extract::State,
    http::StatusCode,
    response::{Json, Response, Sse},
    routing::{get, post},
    Router,
};
use futures_util::StreamExt;
use reqwest::cookie::CookieStore;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio_stream::wrappers::ReceiverStream;
use tower_http::cors::CorsLayer;
use tracing::{debug, error, info};
use xjtu_login::login::Service;

// 全局状态结构
#[derive(Debug)]
struct AppState {
    message_count: usize,
    conversation_id: Option<String>,
    cookie_jar: Arc<reqwest::cookie::Jar>,
    client: Arc<reqwest::Client>,
}

type SharedState = Arc<Mutex<AppState>>;

// 请求���响应结构体
#[derive(Debug, Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Debug, Deserialize)]
struct ChatRequest {
    messages: Vec<ChatMessage>,
    stream: Option<bool>,
    tools: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, Serialize)]
struct Model {
    name: String,
    model: String,
    modified_at: String,
    size: u64,
    digest: String,
}

#[derive(Debug, Serialize)]
struct TagsResponse {
    models: Vec<Model>,
}

#[derive(Debug, Serialize)]
struct ChatResponseMessage {
    role: String,
    content: String,
}

#[derive(Debug, Serialize)]
struct ChatResponse {
    model: String,
    created_at: String,
    message: ChatResponseMessage,
    done: bool,
    success: Option<bool>,
    total_duration: Option<u64>,
    load_duration: Option<u64>,
    prompt_eval_count: Option<u32>,
    prompt_eval_duration: Option<u64>,
    eval_count: Option<u32>,
    eval_duration: Option<u64>,
}

#[derive(Debug, Deserialize, Clone)]
struct XjtuApiResponse {
    event: String,
    answer: Option<String>,
    conversation_id: Option<String>,
}

async fn hello() -> &'static str {
    "Hello, Axum!"
}

async fn get_tags() -> Json<TagsResponse> {
    let tags_response = TagsResponse {
        models: vec![Model {
            name: "deepseek-r1".to_string(),
            model: "deepseek-r1".to_string(),
            modified_at: "2025-06-16T13:21:04.140253471+08:00".to_string(),
            size: 522653767,
            digest: "7df6b6e09427a769808717c0a93cadc4ae99ed4eb8bf5ca557c90846becea435".to_string(),
        }],
    };
    Json(tags_response)
}

async fn chat(
    State(state): State<SharedState>,
    Json(payload): Json<ChatRequest>,
) -> Result<Response, StatusCode> {
    info!("收到客户端请求...");

    let stream = payload.stream.unwrap_or(false);
    info!("stream: {}", stream);

    debug!("客户端请求数据: {:?}", payload);

    // 更新全局状态
    let (last_message, conversation_id, client, cookies) = {
        let mut app_state = state.lock().unwrap();
        let message_count = payload.messages.len();

        if message_count < app_state.message_count || app_state.message_count == 0 {
            app_state.conversation_id = None;
            app_state.message_count = 0;
        }

        let latest_messages: Vec<&ChatMessage> = payload
            .messages
            .iter()
            .skip(app_state.message_count.saturating_sub(message_count))
            .collect();

        let mut last_message = latest_messages
            .iter()
            .filter(|msg| msg.role != "assistant")
            .map(|msg| msg.content.as_str())
            .collect::<Vec<&str>>()
            .join("");

        // 处理工具调用
        if app_state.message_count == 0 && payload.tools.is_some() {
            let tools_json = serde_json::to_string_pretty(&payload.tools).unwrap();
            last_message = format!(
                "用户已允许你调用以下工具。如果你需要使用这些工具，请在回复中用 <tool_call> 标签包裹工具调用的内容。\n\n{}\n{}",
                tools_json, last_message
            );
        }

        app_state.message_count = message_count;
        (
            last_message,
            app_state.conversation_id.clone(),
            app_state.client.clone(),
            app_state
                .cookie_jar
                .cookies(&Url::parse("https://ai.xjtu.edu.cn").unwrap())
                .clone(),
        )
    };

    let target_url =
        "https://ai.xjtu.edu.cn/api/bypass/app/?Version=2023-08-01&Action=ChatQueryInAppCenter";

    let mut request_data = json!({
        "Query": last_message,
        "AppID": "cupupdbt3c2c7tt5hjdg" // DeepSeek R1
    });

    if let Some(conv_id) = conversation_id {
        request_data["ConversationID"] = json!(conv_id);
    }

    dbg!(&request_data);

    let cookies = cookies.unwrap();
    let csrf = cookies.to_str().unwrap();
    let csrf = &csrf[csrf.find("x-csrf-token=").unwrap() + str::len("x-csrf-token=")..];
    let csrf = &csrf[..csrf.find(';').unwrap_or(csrf.len())];

    let response = match client
        .post(target_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header("x-csrf-token", csrf)
        .json(&request_data)
        .send()
        .await
    {
        Ok(resp) => {
            info!("目标 API 响应状态码: {}", resp.status());
            debug!("目标 API 响应头部: {:?}", resp.headers());
            resp
        }
        Err(e) => {
            error!("请求目标 API 失败: {}", e);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    };

    if !response.status().is_success() {
        let status_code = response.status();
        error!("目标 API 返回错误状态码: {}", response.status());
        error!("目标 API 响应体: {:?}", response.text().await);
        return Err(StatusCode::from_u16(status_code.as_u16())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?);
    }

    // 流式响应处理
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, String>>(100);
    let state_clone = state.clone();

    tokio::spawn(async move {
        let mut stream = response.bytes_stream();

        enum Event {
            None,
            Text,
        }
        let mut event: Event = Event::None;
        let mut receiving_event = false;
        let mut receiving_text = false;
        let mut deep_think_output = false;
        let mut deep_think_start_time = 0i64;
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => {
                    if bytes == "event:" {
                        receiving_event = true;
                        continue;
                    }
                    if receiving_event {
                        if bytes == "text" {
                            event = Event::Text;
                        } else {
                            event = Event::None;
                        }
                        receiving_event = false;
                        continue;
                    }
                    if matches!(event, Event::Text) {
                        if bytes == "data:" {
                            receiving_text = true;
                            continue;
                        }
                    }
                    if receiving_text {
                        if bytes.starts_with(b"data: ") {
                            let json_str = String::from_utf8_lossy(&bytes[6..]);
                            if let Ok(data) = serde_json::from_str::<XjtuApiResponse>(&json_str) {
                                {
                                    let data = data.clone();
                                    debug!(
                                        "接收到目标 API 的数据块: {}: {}, {}",
                                        data.conversation_id.unwrap_or_default(),
                                        data.event,
                                        data.answer.unwrap_or_default()
                                    );
                                }
                                // 更新会话ID
                                if let Some(conv_id) = &data.conversation_id {
                                    let mut app_state = state_clone.lock().unwrap();
                                    app_state.conversation_id = Some(conv_id.clone());
                                }

                                if data.event == "message" && data.answer.is_some() {
                                    let sse_data = ChatResponse {
                                        model: "deepseek-r1".to_string(),
                                        created_at: "2025-06-16T05:58:29.564557Z".to_string(),
                                        message: ChatResponseMessage {
                                            role: "assistant".to_string(),
                                            content: data.answer.unwrap_or_default(),
                                        },
                                        done: false,
                                        success: None,
                                        total_duration: None,
                                        load_duration: None,
                                        prompt_eval_count: None,
                                        prompt_eval_duration: None,
                                        eval_count: None,
                                        eval_duration: None,
                                    };
                                    if let Ok(json_data) = serde_json::to_string(&sse_data) {
                                        let _ = tx.send(Ok(format!("{}\n", json_data))).await;
                                    }
                                } else if data.event == "think_message_output_start" {
                                    let sse_data = ChatResponse {
                                        model: "deepseek-r1".to_string(),
                                        created_at: "2025-06-16T05:58:29.564557Z".to_string(),
                                        message: ChatResponseMessage {
                                            role: "assistant".to_string(),
                                            content: "[[深度思考模式已开启]]\n".to_string(),
                                        },
                                        done: false,
                                        success: None,
                                        total_duration: None,
                                        load_duration: None,
                                        prompt_eval_count: None,
                                        prompt_eval_duration: None,
                                        eval_count: None,
                                        eval_duration: None,
                                    };
                                    if let Ok(json_data) = serde_json::to_string(&sse_data) {
                                        let _ = tx.send(Ok(format!("{}\n", json_data))).await;
                                    }
                                    deep_think_start_time = chrono::Utc::now().timestamp_millis();
                                    deep_think_output = true;
                                } else if data.event == "think_message_output_end"
                                    && deep_think_output
                                {
                                    let duration = chrono::Utc::now().timestamp_millis()
                                        - deep_think_start_time;
                                    let sse_data = ChatResponse {
                                        model: "deepseek-r1".to_string(),
                                        created_at: "2025-06-16T05:58:29.564557Z".to_string(),
                                        message: ChatResponseMessage {
                                            role: "assistant".to_string(),
                                            content: format!(
                                                "[[已深度思考: {} 秒]]\n",
                                                (duration / 100) as f64 / 10.0
                                            ),
                                        },
                                        done: false,
                                        success: None,
                                        total_duration: None,
                                        load_duration: None,
                                        prompt_eval_count: None,
                                        prompt_eval_duration: None,
                                        eval_count: None,
                                        eval_duration: None,
                                    };
                                    if let Ok(json_data) = serde_json::to_string(&sse_data) {
                                        let _ = tx.send(Ok(format!("{}\n", json_data))).await;
                                    }
                                    deep_think_output = false;
                                } else if data.event == "message_output_start" {
                                    let sse_data = ChatResponse {
                                        model: "deepseek-r1".to_string(),
                                        created_at: "2025-06-16T05:58:29.564557Z".to_string(),
                                        message: ChatResponseMessage {
                                            role: "assistant".to_string(),
                                            content: "ollama 转换器 (c) 2025, zly2006\n"
                                                .to_string(),
                                        },
                                        done: false,
                                        success: None,
                                        total_duration: None,
                                        load_duration: None,
                                        prompt_eval_count: None,
                                        prompt_eval_duration: None,
                                        eval_count: None,
                                        eval_duration: None,
                                    };
                                    if let Ok(json_data) = serde_json::to_string(&sse_data) {
                                        let _ = tx.send(Ok(format!("{}\n", json_data))).await;
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("读取流数据出错: {}", e);
                    break;
                }
            }
        }

        info!("响应结束。");

        // 发送最终消息
        let final_sse_data = ChatResponse {
            model: "deepseek-r1".to_string(),
            created_at: "2025-06-16T05:58:29.564557Z".to_string(),
            message: ChatResponseMessage {
                role: "assistant".to_string(),
                content: "\n".to_string(),
            },
            done: true,
            success: Some(true),
            total_duration: Some(1000),
            load_duration: Some(100),
            prompt_eval_count: Some(1),
            prompt_eval_duration: Some(10),
            eval_count: Some(0),
            eval_duration: Some(50),
        };

        if let Ok(json_data) = serde_json::to_string(&final_sse_data) {
            let _ = tx.send(Ok(format!("{}\n", json_data))).await;
        }
    });
    if stream {
        let stream = ReceiverStream::new(rx);
        let body = Body::from_stream(stream);

        let response = Response::builder()
            .status(200)
            .header("Content-Type", "text/plain")
            .header("Cache-Control", "no-cache")
            .header("Connection", "keep-alive")
            .body(body)
            .unwrap();

        Ok(response)
    } else {
        // 非流式响应处理
        let mut full_text_resp = String::new();
        let mut rx = rx;
        while let Some(chunk) = rx.recv().await {
            match chunk {
                Ok(data) => {
                    full_text_resp.push_str(&data);
                }
                Err(e) => {
                    error!("接收数据出错: {}", e);
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
            }
        }

        let response_data = ChatResponse {
            model: "deepseek-r1".to_string(),
            created_at: "2025-06-16T05:58:29.564557Z".to_string(),
            message: ChatResponseMessage {
                role: "assistant".to_string(),
                content: full_text_resp,
            },
            done: true,
            success: Some(true),
            total_duration: Some(1000),
            load_duration: Some(100),
            prompt_eval_count: Some(1),
            prompt_eval_duration: Some(10),
            eval_count: Some(0),
            eval_duration: Some(50),
        };

        Ok(Json(response_data).into_response())
    }
}

async fn generate(
    State(state): State<SharedState>,
    Json(payload): Json<ChatRequest>,
) -> Result<Response, StatusCode> {
    chat(State(state), Json(payload)).await
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 初始化日志
    let _ = dotenv::dotenv();
    tracing_subscriber::fmt::init();

    // 创建共享状态
    let result = xjtu_login::login::login(
        Service::AiPlatform,
        &std::env::var("USERNAME").unwrap(),
        &std::env::var("PASSWORD").unwrap(),
    )
    .await?;
    let state = Arc::new(Mutex::new(AppState {
        client: Arc::new(result.client),
        cookie_jar: result.cookie_jar,
        conversation_id: None,
        message_count: 0,
    }));

    // 创建路由
    let app = Router::new()
        .route("/", get(hello))
        .route("/api/tags", get(get_tags))
        .route("/api/chat", post(chat))
        .route("/api/generate", post(generate))
        .layer(CorsLayer::permissive())
        .with_state(state);

    info!("服务器启动在 http://127.0.0.1:3000");

    // 启动服务器
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    axum::serve(listener, app).await?;

    Ok(())
}
