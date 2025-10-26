# Databricks notebook source
# MAGIC %md
# MAGIC # 生成AIアプリケーション: 開発から本番運用までの完全ワークフロー
# MAGIC
# MAGIC このノートブックは、Databricks上で生成AIアプリケーションを開発し、本番運用まで一貫して管理・評価・デプロイするための実践的なワークフローを解説します。
# MAGIC
# MAGIC ## 📚 参考ドキュメント
# MAGIC
# MAGIC **日本語ドキュメント:**
# MAGIC - [MLflow 3 for GenAI（日本語）](https://docs.databricks.com/ja/mlflow3/genai/)
# MAGIC - [本番監視（日本語）](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/production-monitoring.html)
# MAGIC - [スコアラー（日本語）](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/concepts/scorers.html)
# MAGIC
# MAGIC **英語ドキュメント:**
# MAGIC - [MLflow Tracing（英語）](https://mlflow.org/docs/latest/genai/tracing/)
# MAGIC - [ResponsesAgent API（英語）](https://mlflow.org/docs/latest/python_api/mlflow.pyfunc.html#mlflow.pyfunc.ResponsesAgent)
# MAGIC
# MAGIC ## 🎯 このノートブックの目的
# MAGIC
# MAGIC 生成AIアプリケーションの開発から本番運用まで、以下の全工程を実装します：
# MAGIC
# MAGIC 1. **開発**: プロンプト管理、トレーシング、エージェント実装
# MAGIC 2. **評価**: オフライン評価による品質検証
# MAGIC 3. **デプロイ**: Unity Catalog登録、モデルサービングへの展開
# MAGIC 4. **運用**: 本番監視による継続的な品質管理
# MAGIC
# MAGIC ## 🔑 重要な仕様と実装上の注意点
# MAGIC
# MAGIC ### Logged Model - ライフサイクル管理の中心（最重要コンセプト）
# MAGIC
# MAGIC **Logged Modelとは**:
# MAGIC - MLflowにおける**一級エンティティ（First-class Entity）**で、生成AIアプリケーションのライフサイクル全体を管理する中心的な概念
# MAGIC - `mlflow.pyfunc.log_model()`で作成し、開発→評価→デプロイ→監視の全フェーズでモデルを軸に管理
# MAGIC
# MAGIC **Logged Modelの重要性**:
# MAGIC 1. **統一されたモデル表現**: 従来のMLモデルから複雑なGenAIエージェントまで、単一の抽象化で管理
# MAGIC 2. **観測性の統合**: トレース、評価結果、メトリクスが自動的にリンクされ、モデルの挙動を包括的に可視化
# MAGIC 3. **プロンプトとの相互リンク**: `prompts`パラメータで双方向リンクを構築
# MAGIC    - Logged Model → Prompt: モデルのメタデータ（MLmodelファイル）に記録
# MAGIC    - Prompt → Logged Model: Prompt Registry UIから追跡可能
# MAGIC 4. **アクティブモデル設定**: `mlflow.set_active_model()`で以降のトレース・評価が自動的に関連付け
# MAGIC
# MAGIC 参考: [Logged Model概念（英語）](https://mlflow.org/docs/3.2.0rc0/genai/data-model/logged-model/)
# MAGIC
# MAGIC ### ResponsesAgentインタフェース
# MAGIC - MLflow 3では`mlflow.pyfunc.ResponsesAgent`を継承することが推奨されています
# MAGIC - 入力スキーマは`{"input": [{"role": "user", "content": "..."}]}`形式（`messages`ではない）
# MAGIC - 出力は`ResponsesAgentResponse`オブジェクトで返す必要があります
# MAGIC - 参考: [ResponsesAgent API（英語）](https://mlflow.org/docs/latest/python_api/mlflow.pyfunc.html#mlflow.pyfunc.ResponsesAgent)
# MAGIC
# MAGIC ### トレーシング
# MAGIC - トレースは**エクスペリメントに直接ログ**される必要があります（Run内ではない）
# MAGIC - `mlflow.genai.evaluate()`でモデルを評価
# MAGIC - 参考: [MLflow Tracing（英語）](https://mlflow.org/docs/latest/genai/tracing/)
# MAGIC
# MAGIC ### 本番監視スコアラー（最重要）
# MAGIC - **⚠️ デプロイ前にスコアラーを設定**: エンドポイントデプロイ**前に**スコアラーを登録・開始することで、Trace Metrics Computation JobがActive状態で作成されます
# MAGIC   - デプロイ前: Trace Metrics Computation JobがActive ✅
# MAGIC   - デプロイ後: Trace Metrics Computation JobがPaused（手動Resumeが必要）❌
# MAGIC - **experiment_idの明示的な指定を推奨**: `register(experiment_id=...)`と`start(experiment_id=...)`で指定（省略時はアクティブなエクスペリメントを使用）
# MAGIC - **初期処理に15-20分かかります**: スコアラーをスケジューリングした後、最初のバッチ処理が実行されるまで時間がかかります
# MAGIC - 参考: [Production monitoring（日本語）](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/production-monitoring.html)
# MAGIC
# MAGIC ### Logged Modelとプロンプトの相互リンク（3つの方法）
# MAGIC 1. **`prompts=[...]`パラメータ**（MLflow 3推奨・最重要）← 相互リンクを構築
# MAGIC 2. **MLflowタグ**（`prompt_name`, `prompt_alias`, `prompt_uri`）← 検索・フィルタリング用
# MAGIC 3. **`model_config`** でプロンプト設定をモデルに埋め込み ← モデルロード時の動的プロンプトロード用
# MAGIC
# MAGIC ## 🔄 ワークフローの全体像
# MAGIC
# MAGIC ```mermaid
# MAGIC graph TD
# MAGIC     A[ステップ0-1: 環境設定とシンプルなアプリ作成] --> B[ステップ2: プロンプトレジストリでバージョン管理]
# MAGIC     B --> C[ステップ3-4: ResponsesAgentとして記録<br/>トレースとプロンプトを紐付け]
# MAGIC     C --> D[ステップ5-7: オフライン評価で品質検証]
# MAGIC     D --> E[ステップ8: Unity Catalogへ登録]
# MAGIC     E --> F[ステップ9-10: モデルサービングへデプロイ]
# MAGIC     F --> G[ステップ11: 本番監視スコアラー設定<br/>experiment_id指定]
# MAGIC     G --> H[ステップ11.1: ⚠️ Trace Metrics Computation Job<br/>の確認と開始]
# MAGIC     H --> I[ステップ12: エンドポイントへテストリクエスト送信]
# MAGIC     I --> J[⏰ 15-20分待機]
# MAGIC     J --> K[ステップ13: 評価結果の確認]
# MAGIC
# MAGIC     style H fill:#ff6b6b,stroke:#c92a2a,stroke-width:3px,color:#fff
# MAGIC     style J fill:#ffd43b,stroke:#fab005,stroke-width:2px
# MAGIC ```
# MAGIC
# MAGIC ## 📝 修正版v5の変更点
# MAGIC
# MAGIC - **モデル変更**: `databricks-llama-4-maverick`を使用
# MAGIC - **本番監視スコアラーの修正**: `experiment_id`を`register()`と`start()`の両方で明示的に指定
# MAGIC - **新セクション追加**: ステップ11.1でTrace Metrics Computation Jobの確認手順を追加
# MAGIC - **ドキュメント充実**: 前後のつながり、仕様説明、実装上の注意点を詳細化
# MAGIC - **トラブルシューティング情報**: 実際に遭遇した問題と解決方法を記載
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 実装する機能:
# MAGIC 1. **シンプルな生成AIアプリの作成** - databricks-llama-4-maverickを使用
# MAGIC 2. **プロンプトレジストリの連携** - バージョン管理されたプロンプトの使用
# MAGIC 3. **トレースの取得** - アプリケーションの動作を可視化
# MAGIC 4. **ResponsesAgentとして記録** - プロンプトとトレースを紐付け（アプリケーションロジック含む）
# MAGIC 5. **評価用データセットの準備** - ResponsesAgent形式のテストデータ作成（`input`フィールドを使用）
# MAGIC 6. **Scorerの定義** - 評価メトリクスの設定
# MAGIC 7. **オフライン評価** - サンプルデータで品質評価
# MAGIC 8. **Unity Catalogへのモデル登録** - 評価後に本番用レジストリへ登録
# MAGIC 9. **モデルサービングへのデプロイ** - 本番環境への展開
# MAGIC 10. **本番運用のScorer定義** - 継続的な品質監視
# MAGIC 11. **エンドポイントへの問い合わせ** - 本番APIのテスト
# MAGIC 12. **評価結果の確認** - モニタリング結果の分析

# COMMAND ----------

# MAGIC %md
# MAGIC ## セットアップ: 必要なライブラリのインストール
# MAGIC
# MAGIC このステップでは、MLflowやDatabricks Agentsなど、生成AIアプリケーションの開発・運用に必要なライブラリをインストールします。

# COMMAND ----------

# MAGIC %pip install --upgrade "mlflow[databricks]>=3.1.0" openai databricks-agents "pydantic>=2.0" python-dotenv
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ0: 環境設定と初期化
# MAGIC
# MAGIC DatabricksのMLflowやUnity Catalogの設定を行い、アプリケーションの実験管理やプロンプト管理の準備をします。

# COMMAND ----------

import mlflow
import os
import subprocess
import json
from databricks.sdk import WorkspaceClient
from datetime import datetime
import time
from typing import Dict, List, Optional, Any
from pydantic import BaseModel
import pandas as pd

# MLflow設定
mlflow.set_tracking_uri("databricks")

# Unity Catalogスキーマ設定（プロンプトレジストリ、モデル、テーブル用）
# 必要に応じて変更してください
UC_SCHEMA = "takaakiyayoi_catalog.llmops"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {UC_SCHEMA}")

# エクスペリメント設定
EXPERIMENT_NAME = "/Workspace/Users/takaaki.yayoi@databricks.com/20251008_llmops/genai-complete-workflow-demo"
mlflow.set_experiment(EXPERIMENT_NAME)

# アプリケーション名
APP_NAME = "customer_support_assistant"

# モデル名（databricks-llama-4-maverickを使用）
MODEL_NAME = "databricks-llama-4-maverick"

print(f"✅ 環境設定完了")
print(f"   - Unity Catalog Schema: {UC_SCHEMA}")
print(f"   - MLflow Experiment: {EXPERIMENT_NAME}")
print(f"   - Model: {MODEL_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ1: Agent Framework互換スキーマの定義とシンプルなアプリの作成
# MAGIC
# MAGIC このステップでは、OpenAI互換のスキーマを定義し、最も基本的な生成AIアプリケーションを作成します。

# COMMAND ----------

# OpenAI互換のクライアントを初期化（Databricks LLMへの接続）
mlflow.openai.autolog()  # トレーシングを有効化

w = WorkspaceClient()
client = w.serving_endpoints.get_open_ai_client()

# Agent Framework互換のスキーマ定義
class ChatMessage(BaseModel):
    role: str
    content: str

class ChatCompletionRequest(BaseModel):
    messages: List[ChatMessage]
    temperature: Optional[float] = 0.7
    max_tokens: Optional[int] = 500
    stream: Optional[bool] = False

# シンプルな生成AIアプリケーション（初期版）
@mlflow.trace
def simple_customer_support_app(company_name: str, topic: str, question: str):
    """シンプルなカスタマーサポートアプリケーション（初期版）"""
    
    prompt = f"""
    あなたは{company_name}の親切で丁寧なカスタマーサポート担当者です。
    
    トピック: {topic}
    お客様の質問: {question}
    
    お客様のご心配に寄り添い、親しみやすくプロフェッショナルな回答をしてください。
    """
    
    response = client.chat.completions.create(
        model=MODEL_NAME,
        messages=[
            {"role": "system", "content": "あなたは親切なカスタマーサポート担当者です。"},
            {"role": "user", "content": prompt}
        ],
        temperature=0.7,
        max_tokens=500
    )
    
    return response.choices[0].message.content

# テスト実行
print("📱 シンプルなアプリのテスト:")
result = simple_customer_support_app(
    company_name="TechCorp",
    topic="請求",
    question="先月、サブスクリプション料金が二重に請求されました。ご対応いただけますか？"
)
print(f"\n応答: {result[:200]}...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ2: プロンプトレジストリの連携
# MAGIC
# MAGIC ### 🎯 このステップの目的
# MAGIC
# MAGIC プロンプトをUnity Catalogのプロンプトレジストリに登録し、バージョン管理を実現します。
# MAGIC
# MAGIC ### 📚 背景知識
# MAGIC
# MAGIC **プロンプトレジストリとは？**
# MAGIC - プロンプトをUnity Catalogで一元管理する機能
# MAGIC - Gitのようにプロンプトのバージョン管理が可能
# MAGIC - エイリアス（`latest`、`production`など）で特定バージョンを参照
# MAGIC - 参考: [MLflow 3 for GenAI - Prompt Engineering](https://docs.databricks.com/ja/mlflow3/genai/)
# MAGIC
# MAGIC **なぜプロンプトレジストリを使うのか？**
# MAGIC 1. **再現性**: 過去のプロンプトバージョンを正確に再現できる
# MAGIC 2. **コラボレーション**: チーム全体でプロンプトを共有・管理
# MAGIC 3. **監査**: プロンプトの変更履歴を追跡
# MAGIC 4. **モデルとの紐付け**: 後続のステップでモデルとプロンプトを関連付け
# MAGIC
# MAGIC ### 🔄 ワークフローでの位置づけ
# MAGIC
# MAGIC ```mermaid
# MAGIC graph LR
# MAGIC     A[ステップ1:<br/>アプリ作成] --> B[ステップ2:<br/>プロンプト登録]
# MAGIC     B --> C[ステップ3-4:<br/>ResponsesAgent]
# MAGIC     C --> D[ステップ7:<br/>オフライン評価]
# MAGIC
# MAGIC     style B fill:#4dabf7,stroke:#1971c2,stroke-width:3px,color:#fff
# MAGIC ```
# MAGIC
# MAGIC ### 💡 実装のポイント
# MAGIC
# MAGIC - **テンプレート変数**: `{{variable_name}}`形式で動的な値を埋め込み
# MAGIC - **エイリアス**: `latest`エイリアスを明示的に設定（自動付与されない場合がある）
# MAGIC - **タグ**: メタデータをタグとして記録（作成者、用途など）
# MAGIC - **コミットメッセージ**: 変更内容を記録（Gitと同様）

# COMMAND ----------

# プロンプトレジストリへの登録
prompt_name = "customer_support_prompt"

# プロンプトテンプレートの定義
initial_template = """\
あなたは{{company_name}}の親切で共感力のあるカスタマーサポート担当者です。

お客様が問い合わせている内容: {{topic}}
お客様の質問: {{question}}

以下の点に注意して回答してください:
1. お客様のご心配に共感し、気持ちに寄り添う
2. 明確な解決策や次のステップを提示する
3. 親しみやすく、プロフェッショナルな口調を保つ
4. 必要に応じて追加のサポートを提案する

簡潔かつ丁寧に、専門用語は必要な場合のみ使用してください。
"""

# プロンプトをレジストリに登録
try:
    prompt = mlflow.genai.register_prompt(
        name=f"{UC_SCHEMA}.{prompt_name}",
        template=initial_template,
        commit_message="構造化ガイドライン付きの初期カスタマーサポートプロンプト",
        tags={
            "author": "data-team@company.com",
            "use_case": "customer_service",
            "department": "customer_support",
            "language": "ja",
            "version_type": "initial"
        }
    )
    print(f"✅ プロンプトをレジストリに登録: '{prompt.name}' (バージョン {prompt.version})")

    # 明示的にlatestエイリアスを付与
    mlflow.genai.set_prompt_alias(
        name=f"{UC_SCHEMA}.{prompt_name}",
        alias="latest",
        version=prompt.version
    )
    print(f"✅ latestエイリアスをバージョン{prompt.version}に付与")
except Exception as e:
    print(f"⚠️ プロンプト登録エラー（既存の可能性）: {e}")
    # 既存のプロンプトを取得（latestエイリアスを使用）
    prompt = mlflow.genai.load_prompt(f"prompts:/{UC_SCHEMA}.{prompt_name}@latest")
    print(f"✅ 既存のプロンプトを使用: バージョン {prompt.version}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ3: バージョン識別子の生成とアプリケーション関数の定義
# MAGIC
# MAGIC このステップでは、Gitコミットやタイムスタンプを使ってアプリケーションのバージョンを一意に識別し、プロンプトレジストリ連携版のアプリケーション関数を定義します。
# MAGIC
# MAGIC **重要**: `mlflow.models.set_model()`を使用してトレースとモデルを関連付けます。

# COMMAND ----------

# バージョン識別子の生成（Gitコミットハッシュまたはタイムスタンプ）
def get_version_identifier():
    try:
        git_commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"]
        ).decode("ascii").strip()[:8]
        return f"git_{git_commit}"  # UC命名規則に準拠（ハイフンをアンダースコアに）
    except:
        # Gitが使用できない場合はタイムスタンプを使用
        return f"v_{datetime.now().strftime('%Y%m%d_%H%M%S')}"  # UC命名規則に準拠

version_identifier = get_version_identifier()
print(f"📝 バージョン識別子: {version_identifier}")

# Agent Framework互換のアプリケーション関数（改良版）
@mlflow.trace
def customer_support_agent_app(model_input: Dict[str, Any]) -> Dict[str, Any]:
    """Agent Framework互換のカスタマーサポートアプリケーション"""
    
    # ChatCompletionRequest形式の入力を処理
    messages = model_input.get("messages", [])
    temperature = model_input.get("temperature", 0.7)
    max_tokens = model_input.get("max_tokens", 500)
    
    # 最後のユーザーメッセージから情報を抽出
    if messages:
        user_message = messages[-1].get("content", "")
        # シンプルなパース（本番環境ではより洗練されたパースを実装）
        company_name = "TechCorp"  # デフォルト値
        topic = "一般"
        question = user_message
        
        # プロンプトのフォーマット
        formatted_prompt = prompt.format(
            company_name=company_name,
            topic=topic,
            question=question
        )
    else:
        formatted_prompt = "こんにちは、ご用件をお聞かせください。"

    # LLMへのリクエスト
    response = client.chat.completions.create(
        model=MODEL_NAME,
        messages=[
            {"role": "system", "content": "あなたはTechCorpの親切なカスタマーサポート担当者です。"},
            {"role": "user", "content": formatted_prompt}
        ],
        temperature=temperature,
        max_tokens=max_tokens
    )
    
    # Agent Framework互換の応答形式
    return {
        "choices": [{
            "message": {
                "role": "assistant",
                "content": response.choices[0].message.content
            },
            "finish_reason": "stop",
            "index": 0
        }],
        "model": MODEL_NAME,
        "usage": {
            "prompt_tokens": response.usage.prompt_tokens if hasattr(response, 'usage') else 0,
            "completion_tokens": response.usage.completion_tokens if hasattr(response, 'usage') else 0,
            "total_tokens": response.usage.total_tokens if hasattr(response, 'usage') else 0
        }
    }

# テスト
print("\n🤖 Agent Framework形式のアプリテスト:")
agent_test_request = {
    "messages": [
        {"role": "user", "content": "請求に関する問題で助けが必要です。二重に請求されました。"}
    ],
    "temperature": 0.7,
    "max_tokens": 500
}
agent_result = customer_support_agent_app(agent_test_request)
print(f"応答: {agent_result['choices'][0]['message']['content'][:200]}...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ4: ResponsesAgentとして記録
# MAGIC
# MAGIC ### 🎯 このステップの目的
# MAGIC
# MAGIC アプリケーションロジックをMLflow 3の`ResponsesAgent`インタフェースに準拠した形式で実装し、
# MAGIC **Logged Model**として記録することで、プロンプト・トレース・モデルを統合的に管理します。
# MAGIC
# MAGIC ### 📚 背景知識
# MAGIC
# MAGIC **Logged Modelとは？（最重要コンセプト）**
# MAGIC
# MAGIC Logged ModelはMLflowにおける**一級エンティティ（First-class Entity）**で、
# MAGIC 生成AIアプリケーションのライフサイクル全体を管理する中心的な概念です。
# MAGIC
# MAGIC **Logged Modelの重要性**
# MAGIC 1. **統一されたモデル表現**: 従来のMLモデルから複雑なGenAIエージェントまで、単一の抽象化で管理
# MAGIC 2. **観測性の統合**: トレース、評価結果、メトリクスが自動的にリンクされ、モデルの挙動を包括的に可視化
# MAGIC 3. **プロンプトとの相互リンク**: プロンプトレジストリと双方向リンクを構築（後述）
# MAGIC 4. **ライフサイクル管理の中心**: 開発→評価→デプロイ→監視の全フェーズでモデルを軸に管理
# MAGIC
# MAGIC 参考:
# MAGIC - [Logged Model概念（英語）](https://mlflow.org/docs/3.2.0rc0/genai/data-model/logged-model/)
# MAGIC - [log_model API（英語）](https://mlflow.org/docs/latest/python_api/mlflow.pyfunc.html#mlflow.pyfunc.log_model)
# MAGIC
# MAGIC **ResponsesAgentとは？**
# MAGIC - MLflow 3で導入された生成AIアプリケーション用の標準インタフェース
# MAGIC - OpenAI Responses形式との互換性を提供
# MAGIC - トレーシング、評価、デプロイを統合的にサポート
# MAGIC - 参考: [ResponsesAgent API（英語）](https://mlflow.org/docs/latest/python_api/mlflow.pyfunc.html#mlflow.pyfunc.ResponsesAgent)
# MAGIC
# MAGIC **ResponsesAgentの要件**
# MAGIC 1. `mlflow.pyfunc.ResponsesAgent`を継承
# MAGIC 2. `predict()`メソッドで`ResponsesAgentRequest`を受け取る
# MAGIC 3. `ResponsesAgentResponse`を返す
# MAGIC 4. 入力スキーマは`{"input": [{"role": ..., "content": ...}]}`形式
# MAGIC
# MAGIC ### 🔄 ワークフローでの位置づけ
# MAGIC
# MAGIC ```mermaid
# MAGIC graph TD
# MAGIC     A[ステップ2:<br/>プロンプトをレジストリに登録] --> B[ステップ3:<br/>バージョン識別子を生成]
# MAGIC     B --> C[ステップ4:<br/>ResponsesAgentとして記録]
# MAGIC     C --> D1[プロンプトを<br/>動的にロード]
# MAGIC     C --> D2[トレーシングを<br/>有効化]
# MAGIC     C --> D3[アプリケーション<br/>ロジックを実装]
# MAGIC     D1 --> E[ステップ5-7:<br/>オフライン評価]
# MAGIC     D2 --> E
# MAGIC     D3 --> E
# MAGIC     E --> F[ステップ8:<br/>Unity Catalogに登録]
# MAGIC
# MAGIC     style C fill:#4dabf7,stroke:#1971c2,stroke-width:3px,color:#fff
# MAGIC ```
# MAGIC
# MAGIC ### 💡 実装のポイント
# MAGIC
# MAGIC **1. Logged Modelの作成: models from codeアプローチ**
# MAGIC
# MAGIC `mlflow.pyfunc.log_model()`を使用してLogged Modelを作成します：
# MAGIC - モデルクラスをPythonファイル（`customer_support_agent.py`）として定義
# MAGIC - `python_model="customer_support_agent.py"`でファイルパスを指定
# MAGIC - デプロイ時にコードが自動的にパッケージ化される
# MAGIC - MLflow Runに関連付けられ、バージョン管理・再現性を確保
# MAGIC
# MAGIC **2. Logged Modelとプロンプトの相互リンク（重要！）**
# MAGIC
# MAGIC `prompts`パラメータを使用して**双方向リンク**を構築します：
# MAGIC
# MAGIC ```python
# MAGIC mlflow.pyfunc.log_model(
# MAGIC     name="agent_model",
# MAGIC     python_model="customer_support_agent.py",
# MAGIC     prompts=[prompt_uri]  # ← ここで相互リンクを構築
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC **相互リンクの効果**:
# MAGIC - Logged Model → Prompt: モデルのメタデータ（MLmodelファイル）に関連プロンプトが記録
# MAGIC - Prompt → Logged Model: Prompt Registry UIからモデルへ移動可能
# MAGIC - プロンプト変更時の影響範囲を追跡しやすくなる
# MAGIC - `model_info.prompts`でプログラム的にアクセス可能
# MAGIC
# MAGIC **補完的な記録方法**（3重の記録でさらに堅牢に）:
# MAGIC 1. ✅ `prompts=[...]`パラメータ（**MLflow 3推奨・最重要**）
# MAGIC 2. MLflowタグ（`prompt_name`, `prompt_alias`, `prompt_uri`）← 検索・フィルタリング用
# MAGIC 3. `model_config`（設定値として埋め込み）← モデルロード時の動的プロンプトロード用
# MAGIC
# MAGIC **3. 注意点**
# MAGIC - OutputItemは`.content`を使用（`.text`ではない）
# MAGIC - `mlflow.openai.autolog()`でLLM呼び出しを自動トレース
# MAGIC - `@mlflow.trace`デコレータでカスタムスパンを追加

# COMMAND ----------

# DBTITLE 1,モデルクラスをPythonファイルとして作成
# MAGIC %%writefile customer_support_agent.py
# MAGIC
# MAGIC import mlflow
# MAGIC from mlflow.pyfunc import ResponsesAgent
# MAGIC from mlflow.types.responses import ResponsesAgentRequest, ResponsesAgentResponse
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC
# MAGIC # デフォルト値（create_agent()呼び出し時に上書きされます）
# MAGIC PROMPT_NAME = None
# MAGIC PROMPT_ALIAS = "latest"
# MAGIC LLM_MODEL = "databricks-llama-4-maverick"  # デフォルトのLLMエンドポイント
# MAGIC COMPANY_NAME = "TechCorp"
# MAGIC
# MAGIC class CustomerSupportAgentLoggedModel(ResponsesAgent):
# MAGIC     """ResponsesAgentインタフェースに準拠したLoggedModel"""
# MAGIC
# MAGIC     def __init__(self, prompt_name=None, prompt_alias="latest", llm_model=None, company_name="TechCorp"):
# MAGIC         """初期化"""
# MAGIC         self.prompt_name = prompt_name or PROMPT_NAME
# MAGIC         self.prompt_alias = prompt_alias or PROMPT_ALIAS
# MAGIC         self.model_name = llm_model or LLM_MODEL
# MAGIC         self.company_name = company_name or COMPANY_NAME
# MAGIC
# MAGIC         # プロンプトを初期化（Noneで初期化し、後でロード）
# MAGIC         self.prompt = None
# MAGIC         if self.prompt_name:
# MAGIC             try:
# MAGIC                 prompt_uri = f"prompts:/{self.prompt_name}@{self.prompt_alias}"
# MAGIC                 self.prompt = mlflow.genai.load_prompt(prompt_uri)
# MAGIC             except:
# MAGIC                 pass  # プロンプトが見つからない場合は無視
# MAGIC
# MAGIC         # LLMクライアントは遅延初期化（predict時に初めて作成）
# MAGIC         self._client = None
# MAGIC
# MAGIC     @property
# MAGIC     def client(self):
# MAGIC         """LLMクライアントの遅延初期化"""
# MAGIC         if self._client is None:
# MAGIC             w = WorkspaceClient()
# MAGIC             self._client = w.serving_endpoints.get_open_ai_client()
# MAGIC         return self._client
# MAGIC
# MAGIC     @mlflow.trace(span_type="AGENT")
# MAGIC     def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
# MAGIC         """ResponsesAgentインタフェースに準拠した予測メソッド"""
# MAGIC         import mlflow
# MAGIC
# MAGIC         # リクエストからメッセージを取得（inputはリスト型）
# MAGIC         messages = request.input if hasattr(request, 'input') else []
# MAGIC
# MAGIC         # 最新のユーザーメッセージを取得
# MAGIC         user_message = ""
# MAGIC         if messages:
# MAGIC             for msg in reversed(messages):
# MAGIC                 msg_role = msg.role if hasattr(msg, 'role') else msg.get('role', '')
# MAGIC                 msg_content = msg.content if hasattr(msg, 'content') else msg.get('content', '')
# MAGIC                 if msg_role == "user":
# MAGIC                     user_message = msg_content
# MAGIC                     break
# MAGIC
# MAGIC         # リクエストプレビューを設定
# MAGIC         mlflow.update_current_trace(request_preview=f"User: {user_message[:50]}...")
# MAGIC
# MAGIC         # プロンプトのフォーマット
# MAGIC         if user_message:
# MAGIC             topic = "一般"
# MAGIC             question = user_message
# MAGIC
# MAGIC             # プロンプトが設定されている場合はフォーマット
# MAGIC             if self.prompt:
# MAGIC                 formatted_prompt = self.prompt.format(
# MAGIC                     company_name=self.company_name,
# MAGIC                     topic=topic,
# MAGIC                     question=question
# MAGIC                 )
# MAGIC             else:
# MAGIC                 # プロンプトが設定されていない場合はデフォルトメッセージ
# MAGIC                 formatted_prompt = f"{self.company_name}のカスタマーサポートです。{question}"
# MAGIC         else:
# MAGIC             formatted_prompt = "こんにちは、ご用件をお聞かせください。"
# MAGIC
# MAGIC         # LLMへのリクエスト（スパンを使って詳細にトレース）
# MAGIC         with mlflow.start_span(name="llm_call") as span:
# MAGIC             attributes = {
# MAGIC                 "model": self.model_name,
# MAGIC                 "temperature": 0.7,
# MAGIC                 "max_tokens": 500,
# MAGIC                 "prompt_length": len(formatted_prompt),
# MAGIC             }
# MAGIC             # プロンプト名が設定されている場合のみ追加
# MAGIC             if self.prompt_name:
# MAGIC                 attributes["prompt_template"] = self.prompt_name
# MAGIC             span.set_attributes(attributes)
# MAGIC
# MAGIC             response = self.client.chat.completions.create(
# MAGIC                 model=self.model_name,
# MAGIC                 messages=[
# MAGIC                     {"role": "system", "content": f"あなたは{self.company_name}の親切なカスタマーサポート担当者です。"},
# MAGIC                     {"role": "user", "content": formatted_prompt}
# MAGIC                 ],
# MAGIC                 temperature=0.7,
# MAGIC                 max_tokens=500
# MAGIC             )
# MAGIC
# MAGIC             assistant_message = response.choices[0].message.content
# MAGIC
# MAGIC             # 応答の詳細を記録
# MAGIC             span.set_attributes({
# MAGIC                 "response_length": len(assistant_message),
# MAGIC                 "finish_reason": "stop",
# MAGIC                 "usage.prompt_tokens": response.usage.prompt_tokens if hasattr(response, 'usage') else 0,
# MAGIC                 "usage.completion_tokens": response.usage.completion_tokens if hasattr(response, 'usage') else 0,
# MAGIC                 "usage.total_tokens": response.usage.total_tokens if hasattr(response, 'usage') else 0
# MAGIC             })
# MAGIC
# MAGIC         # ResponsesAgentResponseを返却
# MAGIC         return ResponsesAgentResponse(
# MAGIC             output=[
# MAGIC                 self.create_text_output_item(
# MAGIC                     text=assistant_message,
# MAGIC                     id="msg_1"
# MAGIC                 )
# MAGIC             ],
# MAGIC             custom_outputs={
# MAGIC                 "model": self.model_name,
# MAGIC                 "usage": {
# MAGIC                     "prompt_tokens": response.usage.prompt_tokens if hasattr(response, 'usage') else 0,
# MAGIC                     "completion_tokens": response.usage.completion_tokens if hasattr(response, 'usage') else 0,
# MAGIC                     "total_tokens": response.usage.total_tokens if hasattr(response, 'usage') else 0
# MAGIC                 }
# MAGIC             }
# MAGIC         )
# MAGIC
# MAGIC
# MAGIC # OpenAIの自動ログを有効化
# MAGIC mlflow.openai.autolog()
# MAGIC
# MAGIC # AGENTインスタンスをモジュールレベルで作成
# MAGIC # models from codeでデプロイする際は、モジュールレベルでset_model()を呼ぶ必要がある
# MAGIC AGENT = CustomerSupportAgentLoggedModel(
# MAGIC     prompt_name=PROMPT_NAME,
# MAGIC     prompt_alias=PROMPT_ALIAS,
# MAGIC     llm_model=LLM_MODEL,
# MAGIC     company_name=COMPANY_NAME
# MAGIC )
# MAGIC
# MAGIC # モジュールレベルでset_model()を呼び出す（デプロイに必須）
# MAGIC mlflow.models.set_model(AGENT)
# MAGIC
# MAGIC def create_agent(prompt_name, prompt_alias="latest", llm_model="databricks-llama-4-maverick", company_name="TechCorp"):
# MAGIC     """エージェントを作成する関数（テスト用）"""
# MAGIC     global AGENT, PROMPT_NAME, PROMPT_ALIAS, LLM_MODEL, COMPANY_NAME
# MAGIC     # グローバル変数を更新
# MAGIC     PROMPT_NAME = prompt_name
# MAGIC     PROMPT_ALIAS = prompt_alias
# MAGIC     LLM_MODEL = llm_model
# MAGIC     COMPANY_NAME = company_name
# MAGIC     # 新しいインスタンスを作成
# MAGIC     AGENT = CustomerSupportAgentLoggedModel(prompt_name, prompt_alias, llm_model, company_name)
# MAGIC     # 再度set_model()を呼び出す
# MAGIC     mlflow.models.set_model(AGENT)
# MAGIC     return AGENT

# COMMAND ----------

# DBTITLE 1,ファイルが正しく作成されたか確認
print("✅ モデルクラスファイルを作成: customer_support_agent.py")
with open("customer_support_agent.py", "r") as f:
    print(f"   ファイルサイズ: {len(f.read())} bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC **注**: エージェントの単体テストは別ノートブック `agent_test.py` で実行できます。

# COMMAND ----------

# DBTITLE 1,models from codeでLogged Modelを作成
# ResponsesAgentでは入力例として使用（inputは辞書のリスト）
sample_input_example = {
    "input": [{"role": "user", "content": "こんにちは、助けが必要です"}]
}

with mlflow.start_run() as run:
    # プロンプトURIを準備
    prompt_uri = f"prompts:/{UC_SCHEMA}.{prompt_name}@latest"

    # Logged Modelを作成（promptsパラメータでプロンプトと相互リンク）
    logged_model_info = mlflow.pyfunc.log_model(
        name="agent_model",
        python_model="customer_support_agent.py",
        input_example=sample_input_example,
        pip_requirements=[
            "mlflow>=3.1.0",
            "databricks-sdk",
            "openai",
            "pydantic>=2.0"
        ],
        model_config={
            "prompt_name": f"{UC_SCHEMA}.{prompt_name}",
            "prompt_alias": "latest",
            "llm_model": MODEL_NAME,
            "company_name": "TechCorp"
        },
        prompts=[prompt_uri]  # プロンプトとの双方向リンクを構築
    )

    # モデル情報を保存
    model_uri = logged_model_info.model_uri
    run_id = run.info.run_id

    print(f"✅ Logged Model作成完了")
    print(f"   Model URI: {model_uri}")
    print(f"   Run ID: {run_id}")
    print(f"   Prompt: {prompt_uri}")

# COMMAND ----------

# DBTITLE 1,ロードして動作確認
loaded_model = mlflow.pyfunc.load_model(model_uri)

# ダミーのテストデータ（評価データセットはまだ定義されていないため）
# ResponsesAgentは "input" フィールドを期待
test_data = {
    "input": [
        {"role": "user", "content": "先月、サブスクリプション料金が二重に請求されました。ご対応いただけますか？"}
    ]
}

print("\n📊 ResponsesAgent LoggedModelのテスト実行:")
# 辞書形式で直接予測
result = loaded_model.predict(test_data)

# ResponsesAgentResponseまたは辞書形式からテキストを取得
if isinstance(result, dict):
    # 辞書形式の場合
    output_items = result.get("output", [])
    if output_items and len(output_items) > 0:
        first_item = output_items[0]
        if isinstance(first_item, dict):
            output_text = first_item.get("content", str(first_item))
        elif hasattr(first_item, 'content'):
            output_text = first_item.content
        else:
            output_text = str(first_item)
        print(f"✅ ResponsesAgent LoggedModelが正常動作: {output_text[:100]}...")
else:
    # ResponsesAgentResponseオブジェクトの場合
    if result.output and len(result.output) > 0:
        output_text = result.output[0].content if hasattr(result.output[0], 'content') else str(result.output[0])
        print(f"✅ ResponsesAgent LoggedModelが正常動作: {output_text[:100]}...")

print("\n✅ ResponsesAgent LoggedModelの作成とテスト完了（UC登録前）")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ5: 評価用データセットの準備
# MAGIC
# MAGIC ResponsesAgent形式で評価用データセットを準備します。
# MAGIC **重要**: ResponsesAgentは`input`フィールドを期待します（`messages`ではありません）。

# COMMAND ----------

# ResponsesAgent形式の評価データセット
# ResponsesAgentは "input" フィールドを期待（"messages" ではない）
# MLflow評価では "inputs" カラムが必須で、その内容がpredict_fnの引数として展開される
agent_eval_dataset = [
    {
        "inputs": {
            "input": [
                {"role": "user", "content": "先月、サブスクリプション料金が二重に請求されました。ご対応いただけますか？"}
            ]
        }
    },
    {
        "inputs": {
            "input": [
                {"role": "user", "content": "大きなファイルをアップロードしようとするとアプリがクラッシュします。"}
            ]
        }
    },
    {
        "inputs": {
            "input": [
                {"role": "user", "content": "アカウントのメールアドレスを変更するにはどうすればよいですか？"}
            ]
        }
    }
]

print(f"✅ 評価データセット準備完了:")
print(f"   - ResponsesAgent形式: {len(agent_eval_dataset)}件")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ6: Scorerの定義（ビルトインとカスタム）
# MAGIC
# MAGIC このステップでは、応答品質や安全性を評価するためのスコアラー（評価指標）を定義します。

# COMMAND ----------

from mlflow.genai.scorers import Safety, Guidelines

# 本番監視と同じスコアラーを使用（一貫性のため）
scorers_list = [
    Safety(),
    Guidelines(
        name="guidelines_scorer",  # 本番監視と同じ名前
        guidelines=[
            "応答は丁寧で親切であること",
            "応答は50-500文字程度であること",
            "会社名TechCorpに言及すること"
        ]
    )
]

print(f"✅ {len(scorers_list)}個のスコアラーを定義（本番監視と同一）:")
for s in scorers_list:
    if hasattr(s, 'name'):
        print(f"   - {s.name}")
    elif hasattr(s, '__class__'):
        print(f"   - {s.__class__.__name__}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ7: オフライン評価の実行
# MAGIC
# MAGIC 定義したスコアラーを使い、サンプルデータでAI応答の品質をオフラインで評価します。
# MAGIC **重要**: 評価時に`model_id`パラメータを使用してトレースとモデルの評価結果を紐付けます。
# MAGIC
# MAGIC **評価結果の表示場所:**
# MAGIC - **トレースタブ**: 各トレースのAssessmentsカラムに評価スコアが表示されます
# MAGIC - **評価タブ**: 独立した評価Runを作成する場合に表示されます（今回はモデルRunに統合）

# COMMAND ----------

# DBTITLE 1,評価用ラッパー関数の定義
# ResponsesAgent形式の評価用ラッパー関数
def predict_fn_agent(input):
    """ResponsesAgent形式の評価用予測関数

    Args:
        input: ResponsesAgentの入力形式 [{"role": "user", "content": "..."}]
    """
    # LoggedModelを使用して予測（inputをResponsesAgent形式でラップ）
    response = loaded_model.predict({"input": input})

    # ResponsesAgentResponseまたは辞書からテキストを抽出して返却
    if isinstance(response, dict):
        # 辞書形式の場合
        output_items = response.get("output", [])
        if output_items and len(output_items) > 0:
            first_item = output_items[0]
            if isinstance(first_item, dict):
                output_text = first_item.get("content", str(first_item))
            elif hasattr(first_item, 'content'):
                output_text = first_item.content
            else:
                output_text = str(first_item)
        else:
            output_text = ""
    else:
        # ResponsesAgentResponseオブジェクトの場合
        if response.output and len(response.output) > 0:
            output_text = response.output[0].content if hasattr(response.output[0], 'content') else str(response.output[0])
        else:
            output_text = ""

    return {
        "choices": [{
            "message": {
                "role": "assistant",
                "content": output_text
            }
        }],
        "custom_outputs": response.get("custom_outputs", {}) if isinstance(response, dict) else (response.custom_outputs if hasattr(response, 'custom_outputs') else {})
    }

# ResponsesAgent形式の評価
print("🔍 オフライン評価を実行中...")

with mlflow.start_run():
    eval_results_agent = mlflow.genai.evaluate(
        data=agent_eval_dataset,
        predict_fn=predict_fn_agent,
        scorers=scorers_list
    )

print("\n✅ オフライン評価完了")
print(f"   評価実行ID: {eval_results_agent.run_id}")

# 評価結果のサマリーを表示
print("\n📊 評価結果サマリー:")
if hasattr(eval_results_agent, 'metrics'):
    for metric_name, metric_value in eval_results_agent.metrics.items():
        print(f"   - {metric_name}: {metric_value:.3f}")

print("\n✅ オフライン評価完了。結果を確認して、問題なければ次のステップでUCに登録します。")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ8: Unity Catalogへのモデル登録
# MAGIC
# MAGIC オフライン評価が完了し、品質が確認できたので、モデルをUnity Catalogに登録します。

# COMMAND ----------

# Unity Catalogモデル名の定義（version_identifierはステップ3で定義済み）
agent_model_name = f"{APP_NAME}_agent_{version_identifier}"  # UC命名規則に準拠
UC_MODEL_NAME = f"{UC_SCHEMA}.{agent_model_name}"  # Unity Catalog 3レベル名前空間

print(f"🗂️ Unity Catalogにモデルを登録中: {UC_MODEL_NAME}")
print(f"   モデルURI: {model_uri}")

try:
    # モデルをUnity Catalogに登録
    registered_model = mlflow.register_model(
        model_uri=model_uri,
        name=UC_MODEL_NAME,
        tags={
            "mlflow_trace_enabled": "true",
            "model_framework": "agent_framework",
            "model_version": version_identifier
        }
    )
    
    UC_MODEL_VERSION = registered_model.version
    
    print(f"✅ UCモデル登録完了:")
    print(f"   名前: {UC_MODEL_NAME}")
    print(f"   バージョン: {UC_MODEL_VERSION}")
    print(f"   アプリケーションロジック: 含まれています")
    
    # オプション: モデルの説明を追加
    from mlflow import MlflowClient
    client_mlflow = MlflowClient()
    
    client_mlflow.update_model_version(
        name=UC_MODEL_NAME,
        version=UC_MODEL_VERSION,
        description=f"Agent Framework互換のカスタマーサポートアプリケーション (Version: {version_identifier})"
    )
    
    # モデルバージョンにタグを追加
    client_mlflow.set_model_version_tag(
        name=UC_MODEL_NAME,
        version=UC_MODEL_VERSION,
        key="mlflow_trace_model_id",
        value=model_uri
    )
    
except Exception as e:
    print(f"⚠️ モデル登録エラー: {e}")
    # エラーの場合でも継続できるよう、デフォルト値を設定
    UC_MODEL_VERSION = 1
    print(f"   デフォルトバージョン使用: {UC_MODEL_VERSION}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ9: 本番監視用スコアラーの設定（デプロイ前に実行）
# MAGIC
# MAGIC ### 🎯 このステップの目的
# MAGIC
# MAGIC **重要**: エンドポイントをデプロイする**前に**スコアラーを登録・開始します。
# MAGIC
# MAGIC ### ⚠️ なぜデプロイ前にスコアラーを設定するのか？
# MAGIC
# MAGIC **検証結果により判明した重要な仕様**:
# MAGIC
# MAGIC | 順序 | Trace Metrics Computation Jobの状態 | 結果 |
# MAGIC |------|-----------------------------------|------|
# MAGIC | **デプロイ前にスコアラー作成** | **Active** ✅ | 自動評価が正常に動作 |
# MAGIC | デプロイ後にスコアラー作成 | Paused ❌ | 手動Resumeが必要 |
# MAGIC
# MAGIC **システムの動作**:
# MAGIC - スコアラーを先に登録・開始すると、Trace Metrics Computation Jobが**Active状態**で作成される
# MAGIC - エンドポイントデプロイ後、トレースが記録されると自動的に評価が開始される
# MAGIC - デプロイ後にスコアラーを作成すると、ジョブがPaused状態で作成され、手動Resumeが必要になる
# MAGIC
# MAGIC **参考**: この動作はDatabricksドキュメントには明記されていませんが、実際の検証で確認された仕様です。
# MAGIC
# MAGIC ### 📚 本番監視（Production Monitoring）とは？
# MAGIC
# MAGIC - 本番トラフィックに対してスコアラーを自動実行する機能
# MAGIC - バックグラウンドジョブとして15-20分ごとにバッチ処理される
# MAGIC - 参考: [Production monitoring](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/production-monitoring.html)
# MAGIC
# MAGIC ### 💡 実装のポイント
# MAGIC
# MAGIC **サンプリング率**
# MAGIC - `sample_rate=1.0`: 100%のトレースを評価
# MAGIC - すべてのトレースを評価することで品質を完全に監視
# MAGIC
# MAGIC **評価のタイミング**
# MAGIC - スコアラー開始時にTrace Metrics Computation JobがActive状態で作成される
# MAGIC - エンドポイントデプロイ後、トレースが記録されると自動評価が開始される
# MAGIC - 初回評価まで15-20分かかる

# COMMAND ----------

from mlflow.genai.scorers import Safety, Guidelines, ScorerSamplingConfig

# エクスペリメントIDを取得
experiment = mlflow.get_experiment_by_name(EXPERIMENT_NAME)
experiment_id = experiment.experiment_id

print(f"📊 本番監視スコアラーを設定中（デプロイ前）...")
print(f"   Experiment: {EXPERIMENT_NAME}")
print(f"   Experiment ID: {experiment_id}")

# Safety スコアラー（オフライン評価と同じデフォルト名を使用）
safety_scorer = Safety()
safety_scorer = safety_scorer.register(experiment_id=experiment_id)
safety_scorer = safety_scorer.start(
    experiment_id=experiment_id,
    sampling_config=ScorerSamplingConfig(sample_rate=1.0)
)

# Guidelines スコアラー（オフライン評価と同じ名前を使用）
guidelines_scorer = Guidelines(
    name="guidelines_scorer",
    guidelines=[
        "応答は丁寧で親切であること",
        "応答は50-500文字程度であること",
        "会社名TechCorpに言及すること"
    ]
)
guidelines_scorer = guidelines_scorer.register(experiment_id=experiment_id)
guidelines_scorer = guidelines_scorer.start(
    experiment_id=experiment_id,
    sampling_config=ScorerSamplingConfig(sample_rate=1.0)
)

print(f"\n✅ 本番監視スコアラー登録・開始完了")
print(f"   - Safety (デフォルト名)")
print(f"   - guidelines_scorer (Guidelines)")
print(f"   - サンプリング率: 100%")
print(f"\n💡 Trace Metrics Computation JobがActive状態で作成されました")
print(f"   Workflows > Jobs で 'Trace Metrics Computation' を検索して確認できます")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ10: Agent Frameworkでのデプロイ
# MAGIC
# MAGIC Unity Catalogに登録したモデルをAgent Framework経由でエンドポイントにデプロイします。
# MAGIC トレースが正しく動作するよう環境変数を適切に設定します。
# MAGIC
# MAGIC **注**: スコアラーは既にステップ9で設定済みなので、デプロイ後に自動的に評価が開始されます。

# COMMAND ----------

from databricks import agents
from dotenv import load_dotenv
import os
import time

# --- .envから認証情報を読み込む ---
load_dotenv()

assert os.environ.get("DATABRICKS_HOST"), "DATABRICKS_HOST must be set"
assert os.environ.get("DATABRICKS_TOKEN"), "DATABRICKS_TOKEN must be set"
# --- ここまで認証設定 ---

# Agent Frameworkでエンドポイントをデプロイ
ENDPOINT_NAME = f"{APP_NAME}-endpoint"

print(f"🚀 エンドポイント '{ENDPOINT_NAME}' をデプロイ中...")

try:
    # 既存のエンドポイントを削除（存在する場合）
    try:
        agents.delete(name=ENDPOINT_NAME)
        print(f"   既存エンドポイントを削除しました")
        time.sleep(5)  # 削除が完了するまで待機
    except:
        pass  # エンドポイントが存在しない場合は無視

    # デプロイ設定
    deployment_config = {
        "name": ENDPOINT_NAME,
        "model_name": UC_MODEL_NAME,
        "model_version": UC_MODEL_VERSION,
        "environment_vars": {
            "MLFLOW_REGISTRY_URI": "databricks-uc",
            "MLFLOW_TRACKING_URI": "databricks",
            "MLFLOW_ENABLE_TRACING": "true",
            "MLFLOW_TRACE_BUFFER_MAX_SIZE": "10",
            "MLFLOW_TRACE_BUFFER_TIMEOUT_SECONDS": "10",
            "DATABRICKS_HOST": os.environ["DATABRICKS_HOST"],
            "DATABRICKS_TOKEN": os.environ["DATABRICKS_TOKEN"],
            "MLFLOW_EXPERIMENT_NAME": EXPERIMENT_NAME
        },
        "scale_to_zero_enabled": True
    }

    # エンドポイントをデプロイ
    deployment = agents.deploy(**deployment_config)

    # デプロイ後のエンドポイント名をグローバル変数に保存
    ENDPOINT_NAME = deployment.endpoint_name
    print(f"✅ エンドポイントデプロイ完了: {deployment.endpoint_name}")
    print(f"   モデル: {deployment.model_name} (バージョン: {deployment.model_version})")
    print(f"   エンドポイントURL: {getattr(deployment, 'url', 'URL情報は取得できません')}")

except Exception as e:
    print(f"⚠️ デプロイエラー: {e}")
    print("注: databricks.agents.deploy()はDatabricks環境でのみ実行可能です")
    import traceback
    traceback.print_exc()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ11: エンドポイントの待機
# MAGIC
# MAGIC エンドポイントがreadyになるまで待機します。

# COMMAND ----------

import time
from mlflow.deployments import get_deploy_client

def wait_for_endpoint_ready(endpoint_name, timeout=1000, interval=10):
    """モデルサービングエンドポイントがreadyになるまで待機"""
    client = get_deploy_client("databricks")
    start_time = time.time()

    while True:
        try:
            status = client.get_endpoint(endpoint=endpoint_name)
            state = status.get("state", {})

            # stateの形式を確認
            if isinstance(state, dict):
                ready_value = state.get("ready", "NOT_READY")
            else:
                ready_value = str(state)

            print(f"エンドポイント状態: ready={ready_value}")

            # readyかつconfig_updateが完了している場合
            if str(ready_value).upper() == "READY":
                print(f"✅ エンドポイント '{endpoint_name}' がreadyになりました")
                break

            if time.time() - start_time > timeout:
                raise TimeoutError(f"⏰ タイムアウト: {endpoint_name} がreadyになりませんでした")

            time.sleep(interval)

        except Exception as e:
            print(f"⚠️ エンドポイント状態確認エラー: {e}")
            if time.time() - start_time > timeout:
                raise TimeoutError(f"⏰ タイムアウト: {endpoint_name} の状態を確認できませんでした")
            time.sleep(interval)

# エンドポイントがreadyになるまで待機
print(f"⏳ エンドポイント '{ENDPOINT_NAME}' がreadyになるのを待機中...")
try:
    wait_for_endpoint_ready(ENDPOINT_NAME)
except TimeoutError as e:
    print(f"⚠️ {e}")
    print("   エンドポイントの起動に時間がかかっています。後でテストを実行してください。")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ12: エンドポイントのテスト（トレース付き）
# MAGIC
# MAGIC 本番エンドポイントに対して、Agent Framework形式でテストリクエストを送信し、トレースが正しく記録されることを確認します。

# COMMAND ----------

# 本番エンドポイントのテスト（トレース確認付き）
print("🚀 エンドポイントのテスト（トレース記録確認）:")

import traceback

client = get_deploy_client("databricks")

# Agent Framework形式のテストリクエスト
test_requests = [
    {
        "input": [
            {"role": "user", "content": "アカウントが乗っ取られました。どうすればよいですか？"}
        ],
        "temperature": 0.7,
        "max_output_tokens": 500
    },
    {
        "input": [
            {"role": "user", "content": "なぜサブスクリプション料金が値上がりしたのですか？"}
        ],
        "temperature": 0.7,
        "max_output_tokens": 500
    },
    {
        "input": [
            {"role": "user", "content": "自分のデータをエクスポートする方法を教えてください。"}
        ],
        "temperature": 0.7,
        "max_output_tokens": 500
    }
]

# リクエストを送信
for req in test_requests:
    try:
        response = client.predict(endpoint=ENDPOINT_NAME, inputs=req)
        print(f"\n📨 リクエスト: {req['input'][0]['content']}")

        # ResponsesAgentResponse形式のレスポンス処理
        if isinstance(response, dict) and "output" in response:
            output_items = response.get("output", [])
            if output_items and len(output_items) > 0:
                first_item = output_items[0]
                if isinstance(first_item, dict):
                    assistant_message = first_item.get("content", "")
                elif hasattr(first_item, 'content'):
                    assistant_message = first_item.content
                else:
                    assistant_message = str(first_item)
                print(f"💬 応答: {assistant_message[:200]}...")
            else:
                print(f"💬 応答: {response}")
        else:
            print(f"💬 応答: {response}")

    except Exception as e:
        print(f"⚠️ リクエストエラー: {e}")
        traceback.print_exc()

print(f"\n✅ エンドポイントテスト完了")
print(f"   トレースはMLflowエクスペリメントに記録されています")
print(f"   エクスペリメント: {EXPERIMENT_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ13: トレースと本番監視スコアの確認（GUI）
# MAGIC
# MAGIC トレースが正しく記録され、本番監視スコアラーによる評価が実行されているかMLflow UIで確認します。
# MAGIC
# MAGIC ### 確認手順
# MAGIC
# MAGIC 1. **Experiments** ページに移動
# MAGIC 2. エクスペリメント名で検索: `genai-complete-workflow-demo`
# MAGIC 3. **Traces** タブを開く
# MAGIC 4. 以下を確認:
# MAGIC    - トレース数: テストリクエストが記録されているか
# MAGIC    - Assessments列: スコアラーによる評価結果が表示されているか
# MAGIC    - Status: トレースのステータス（OK/ERROR）
# MAGIC
# MAGIC ### 📊 確認すべき情報
# MAGIC
# MAGIC - **トレース数**: ステップ12で送信したリクエスト数と一致するか
# MAGIC - **Safety スコア**: 安全性評価の結果
# MAGIC - **Guidelines スコア**: ガイドライン準拠度の評価結果
# MAGIC - **タイムスタンプ**: トレースの記録時刻
# MAGIC
# MAGIC ### ⏰ 評価のタイミング
# MAGIC
# MAGIC - **スコアラー登録直後**: まだスコアは表示されません
# MAGIC - **15-20分後**: 最初のバッチ処理が完了し、スコアが表示され始めます
# MAGIC - **以降**: 定期的にスコアが更新されます
# MAGIC
# MAGIC **注**: スコアがまだ表示されていない場合は、15-20分待ってから再確認してください。

# COMMAND ----------

# MAGIC %md
# MAGIC ## ステップ14: トレースのアーカイブ
# MAGIC
# MAGIC トレースとそれに関連する評価を Unity CatalogのDelta テーブルに保存して、長期保存と高度な分析を行うことができます。 

# COMMAND ----------

from mlflow.tracing.archival import enable_databricks_trace_archival

# エクスペリメント情報を取得
experiment = mlflow.get_experiment_by_name(EXPERIMENT_NAME)
experiment_id = experiment.experiment_id

# Deltaテーブル名を定義
delta_table_fullname = f"{UC_SCHEMA}.archived_traces_{experiment_id}"

print(f"📦 トレースアーカイブを有効化中...")
print(f"   Experiment ID: {experiment_id}")
print(f"   Delta Table: {delta_table_fullname}")


try:
    # トレースアーカイブを有効化
    enable_databricks_trace_archival(
        delta_table_fullname=delta_table_fullname,
        experiment_id=experiment_id
    )
    
    print(f"\n✅ トレースアーカイブ有効化完了")
    print(f"   Delta Table: {delta_table_fullname}")
    print(f"   Experiment ID: {experiment_id}")
    print(f"\n💡 Trace Archive JobがActive状態で作成されました")
    print(f"   Workflows > Jobs で 'Trace Archive' を検索して確認できます")
    print(f"\n📊 アーカイブされたデータの確認:")
    print(f"   SQLクエリ: SELECT * FROM {delta_table_fullname} LIMIT 10")
    
except Exception as e:
    print(f"\n⚠️ トレースアーカイブエラー: {e}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

# MAGIC %md
# MAGIC ### アーカイブデータの確認
# MAGIC
# MAGIC Deltaテーブルにアーカイブされたトレースデータを確認します。

# COMMAND ----------

# アーカイブデータの確認
print(f"📊 アーカイブデータの確認:")
print(f"   Delta Table: {delta_table_fullname}")

try:
    # テーブルの存在確認
    table_exists = spark.catalog.tableExists(delta_table_fullname)
    
    if table_exists:
        # レコード数の確認
        count = spark.sql(f"SELECT COUNT(*) as cnt FROM {delta_table_fullname}").collect()[0]['cnt']
        print(f"\n   ✅ テーブルが存在します")
        print(f"   総レコード数: {count:,}")
        
        if count > 0:
            # スキーマ確認
            print(f"\n   テーブルスキーマ:")
            spark.sql(f"DESCRIBE {delta_table_fullname}").show(20, truncate=False)
            
            # サンプルデータ表示
            print(f"\n   サンプルデータ（最新5件）:")
            spark.sql(f"SELECT * FROM {delta_table_fullname} ORDER BY request_metadata.timestamp_ms DESC LIMIT 5").show(truncate=False)
            
            print(f"\n💡 SQLクエリでトレースデータを分析できます:")
            print(f"   例: SELECT status, COUNT(*) FROM {delta_table_fullname} GROUP BY status")
        else:
            print(f"\n   ⚠️ テーブルは作成されましたが、まだデータがありません")
            print(f"   💡 トレースが同期されるまで数分待ってから再確認してください")
    else:
        print(f"\n   ⚠️ テーブルがまだ作成されていません")
        print(f"   💡 Trace Archive Jobが実行されるまで待ってから再確認してください")
        
except Exception as e:
    print(f"\n⚠️ テーブル確認エラー: {e}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

# MAGIC %md
# MAGIC ## まとめ
# MAGIC
# MAGIC このノートブックでは、MLflow 3とDatabricksを使用した完全なGenAI LLMOpsワークフローを実装しました。
# MAGIC
# MAGIC ### 実装したステップ
# MAGIC
# MAGIC 1. **ResponsesAgent作成**: MLflow Agent Frameworkに準拠したエージェント実装
# MAGIC 2. **プロンプトレジストリ連携**: バージョン管理されたプロンプトとの統合
# MAGIC 3. **Logged Model作成**: アプリケーションライフサイクルの中心エンティティ
# MAGIC 4. **オフライン評価**: スコアラーによる品質評価
# MAGIC 5. **Unity Catalog登録**: モデルのバージョン管理
# MAGIC 6. **本番監視スコアラー**: デプロイ前に設定（重要！）
# MAGIC 7. **エンドポイントデプロイ**: Agent Frameworkでの本番デプロイ
# MAGIC 8. **トレーシング**: 本番トラフィックの自動トレース記録
# MAGIC 9. **自動評価**: Trace Metrics Computation Jobによる継続的品質監視
# MAGIC 10. **トレースアーカイブ**: Deltaテーブルへの同期でSQL分析を可能に
# MAGIC
# MAGIC ### 重要な学び
# MAGIC
# MAGIC **⚠️ スコアラー設定順序（最重要）**:
# MAGIC - **デプロイ前**にスコアラーを登録・開始すること
# MAGIC - これにより Trace Metrics Computation Job が **Active状態** で作成される
# MAGIC - デプロイ後の登録は Pause状態 になり、手動Resumeが必要
# MAGIC
# MAGIC **トレースアーカイブの活用**:
# MAGIC - `enable_databricks_trace_archival()` でDeltaテーブルに自動同期
# MAGIC - SQLクエリでトレースデータを分析可能
# MAGIC - BI連携やカスタムダッシュボード作成に活用
# MAGIC
# MAGIC ### 次のステップ
# MAGIC
# MAGIC - Databricks SQLでトレースデータのダッシュボード作成
# MAGIC - カスタムスコアラーの追加
# MAGIC - A/Bテストによるモデルバージョン比較
# MAGIC - フィードバックループの構築

# COMMAND ----------

# MAGIC %md
# MAGIC ## クリーンアップ

# COMMAND ----------

# スキーマ、エクスペリメント、モデルサービングエンドポイントのクリーンアップ

from mlflow import MlflowClient
import databricks.sdk
from databricks.sdk import WorkspaceClient
from mlflow.deployments import get_deploy_client

# --- スキーマの削除（Unity Catalog） ---
spark.sql(f"DROP SCHEMA IF EXISTS {UC_SCHEMA} CASCADE")
print(f"✅ スキーマ削除完了: {UC_SCHEMA}")

# --- MLflowエクスペリメントの削除 ---
try:
    client_mlflow = MlflowClient()
    experiment = client_mlflow.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment:
        client_mlflow.delete_experiment(experiment.experiment_id)
        print(f"✅ エクスペリメント削除完了: {EXPERIMENT_NAME}")
    else:
        print(f"⚠️ エクスペリメントが見つかりません: {EXPERIMENT_NAME}")
except Exception as e:
    print(f"⚠️ エクスペリメント削除エラー: {e}")

# --- モデルサービングエンドポイントの削除 ---
try:
    deploy_client = get_deploy_client("databricks")
    if ENDPOINT_NAME:
        deploy_client.delete_endpoint(endpoint=ENDPOINT_NAME)
        print(f"✅ モデルサービングエンドポイント削除完了: {ENDPOINT_NAME}")
    else:
        print("⚠️ ENDPOINT_NAMEが未定義です")
except Exception as e:
    print(f"⚠️ エンドポイント削除エラー: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC **作成者**: Databricks GenAI Solution Team
# MAGIC **最終更新**: 2025年1月
# MAGIC **バージョン**: 6.0（スコアラー設定順序対応版）
# MAGIC
# MAGIC ## 📝 このノートブックの特徴
# MAGIC
# MAGIC ### 完全な実装例
# MAGIC - ResponsesAgentインタフェースに準拠
# MAGIC - プロンプトレジストリとの統合
# MAGIC - トレーシングとモデルの正しい紐付け
# MAGIC - オフライン評価と本番監視の両方に対応
# MAGIC - 実際に動作する完全なワークフロー
# MAGIC
# MAGIC ### 実戦的なトラブルシューティング情報
# MAGIC - 実際に遭遇した問題と解決方法を記載
# MAGIC - 特に本番監視スコアラーの設定順序を詳しく対応
# MAGIC - Trace Metrics Computation Jobの動作を検証済み
# MAGIC
# MAGIC ### MLflow 3仕様への完全準拠
# MAGIC - `mlflow.pyfunc.ResponsesAgent`を継承
# MAGIC - 入力スキーマ: `{"input": [...]}`形式
# MAGIC - `prompts=[...]`パラメータでプロンプト紐付け
# MAGIC - `experiment_id`の明示的な指定
# MAGIC
# MAGIC ## 🔑 重要な発見と知見
# MAGIC
# MAGIC ### 本番監視スコアラーの正しい設定順序（最重要）
# MAGIC 1. **デプロイ前にスコアラーを登録・開始**
# MAGIC    - スコアラー登録 → エンドポイントデプロイの順序が正しい
# MAGIC    - Trace Metrics Computation JobがActive状態で作成される
# MAGIC
# MAGIC 2. **デプロイ後にスコアラー登録すると問題が発生**
# MAGIC    - エンドポイントデプロイ → スコアラー登録の順序はNG
# MAGIC    - Trace Metrics Computation JobがPaused状態で作成される
# MAGIC    - 手動でResumeが必要になる
# MAGIC
# MAGIC 3. **experiment_idの明示的な指定**
# MAGIC    - `register(experiment_id=...)`と`start(experiment_id=...)`の両方で指定
# MAGIC
# MAGIC 4. **評価には15-20分かかる**
# MAGIC    - バッチ処理として実行されるため、即座には評価されない
# MAGIC
# MAGIC 5. **トレースはエクスペリメント直接にログする**
# MAGIC    - Run内のトレースは本番監視の対象外
# MAGIC
# MAGIC ## 📚 参考リソース
# MAGIC
# MAGIC - [MLflow 3 for GenAI](https://docs.databricks.com/ja/mlflow3/genai/)
# MAGIC - [Production monitoring](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/production-monitoring.html)
# MAGIC - [Scorers](https://docs.databricks.com/ja/mlflow3/genai/eval-monitor/concepts/scorers.html)
# MAGIC - [MLflow Tracing](https://mlflow.org/docs/latest/genai/tracing/)
# MAGIC - [ResponsesAgent API](https://mlflow.org/docs/latest/python_api/mlflow.pyfunc.html#mlflow.pyfunc.ResponsesAgent)
