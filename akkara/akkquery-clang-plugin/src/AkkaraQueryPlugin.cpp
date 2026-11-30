/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkquery-clang-plugin/src/AkkaraQueryPlugin.cpp
#include "clang/AST/ASTConsumer.h"
#include "clang/AST/DeclCXX.h"
#include "clang/AST/DeclTemplate.h"
#include "clang/AST/Stmt.h"
#include "clang/AST/Expr.h"
#include "clang/AST/ExprCXX.h"
#include "clang/AST/OperationKinds.h"
#include "clang/AST/RecursiveASTVisitor.h"
#include "clang/Basic/Diagnostic.h"
#include "clang/Frontend/CompilerInstance.h"
#include "clang/Frontend/FrontendPluginRegistry.h"
#include "clang/Lex/Lexer.h"
#include "clang/Rewrite/Core/Rewriter.h"

#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/StringRef.h"
#include "llvm/Support/FileSystem.h"
#include "llvm/Support/raw_ostream.h"

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace akkara::query_plugin {
    namespace {
        [[nodiscard]] bool oneOf(llvm::StringRef name, std::initializer_list<llvm::StringRef> choices) {
            return std::find(choices.begin(), choices.end(), name) != choices.end();
        }

        [[nodiscard]] bool isStandardCharacterAllocator(const clang::CXXRecordDecl* record) {
            const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(record);
            return spec != nullptr && spec->isInStdNamespace() && spec->getName() == "allocator" &&
                spec->getTemplateArgs().get(0).getAsType()->isAnyCharacterType();
        }

        [[nodiscard]] bool isStandardString(const clang::CXXRecordDecl* record) {
            const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(record);
            if (spec == nullptr || !spec->isInStdNamespace()) { return false; }
            const auto name = spec->getName();
            if (name != "basic_string" && name != "basic_string_view") { return false; }

            // Custom traits and allocators can execute user code.
            const auto args = spec->getTemplateArgs().asArray();
            if (!args[0].getAsType()->isAnyCharacterType()) { return false; }
            const auto* traits = args[1].getAsType()->getAsCXXRecordDecl();
            if (traits == nullptr || !traits->isInStdNamespace() || traits->getName() != "char_traits") { return false; }
            if (name == "basic_string_view") { return true; }
            return isStandardCharacterAllocator(args[2].getAsType()->getAsCXXRecordDecl());
        }

        [[nodiscard]] bool inNamespace(const clang::DeclContext* context, llvm::StringRef name) {
            const auto* ns = context == nullptr ? nullptr : llvm::dyn_cast<clang::NamespaceDecl>(context->getRedeclContext());
            while (ns != nullptr && ns->isInline()) { ns = llvm::dyn_cast<clang::NamespaceDecl>(ns->getParent()); }
            if (ns == nullptr) { return false; }
            const auto [parent, leaf] = name.rsplit("::");
            return leaf.empty() ? ns->getName() == parent && ns->getParent()->isTranslationUnit() :
                ns->getName() == leaf && inNamespace(ns->getParent(), parent);
        }

        [[nodiscard]] bool isStandardRecord(const clang::CXXRecordDecl* record) {
            if (record == nullptr || !record->isInStdNamespace()) { return false; }
            return isStandardString(record) || oneOf(record->getName(), {
                "vector", "array", "span", "deque", "list",
                "map", "unordered_map", "set", "unordered_set",
                "pair", "tuple", "optional", "variant", "initializer_list",
            });
        }

        [[nodiscard]] bool canReadField(clang::QualType type) {
            if (type->isArithmeticType() || type->isEnumeralType()) { return !type->isSpecificBuiltinType(clang::BuiltinType::LongDouble); }
            const auto* record = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
            if (record == nullptr || !record->isInStdNamespace()) { return false; }
            const auto args = record->getTemplateArgs().asArray();
            const auto name = record->getName();
            if (isStandardString(record)) {
                return name == "basic_string" && args[0].getAsType()->isCharType();
            }
            if (name == "vector" || name == "optional" || name == "array") {
                const auto* allocator = name == "vector" ? args[1].getAsType()->getAsCXXRecordDecl() : nullptr;
                return (name != "vector" || (allocator != nullptr && allocator->isInStdNamespace() &&
                    allocator->getIdentifier() != nullptr && allocator->getName() == "allocator")) && canReadField(args[0].getAsType());
            }
            if (name == "map" || name == "unordered_map" || name == "pair") {
                if (!canReadField(args[0].getAsType()) || !canReadField(args[1].getAsType())) { return false; }
                if (name == "pair") { return true; }
                const auto* comparer = args[2].getAsType()->getAsCXXRecordDecl();
                if (comparer == nullptr || !comparer->isInStdNamespace()) { return false; }
                if (name == "map") { return comparer->getName() == "less" || comparer->getName() == "greater"; }
                const auto* equality = args[3].getAsType()->getAsCXXRecordDecl();
                return comparer->getName() == "hash" && equality != nullptr &&
                    equality->isInStdNamespace() && equality->getName() == "equal_to";
            }
            if (name == "tuple" && args[0].getKind() == clang::TemplateArgument::Pack) {
                return std::all_of(args[0].pack_begin(), args[0].pack_end(), [](const auto& arg) { return canReadField(arg.getAsType()); });
            }
            return false;
        }

        [[nodiscard]] bool withinNamespace(const clang::DeclContext* context, llvm::StringRef name) {
            for (; context != nullptr; context = context->getParent()) {
                if (inNamespace(context, name)) { return true; }
            }
            return false;
        }

        [[nodiscard]] bool isLibraryIterator(clang::QualType type) {
            const auto* record = type->getAsCXXRecordDecl();
            if (record == nullptr || record->getIdentifier() == nullptr) { return false; }
            const auto name = record->getName();
            const auto* scope = record->getDeclContext();
            return (inNamespace(scope, "__gnu_cxx") && name == "__normal_iterator") ||
                (withinNamespace(scope, "std") &&
                    (name.contains("iterator") || name == "__wrap_iter" || name == "__bounded_iter"));
        }

        [[nodiscard]] bool isRangeOperation(const clang::CXXOperatorCallExpr* op) {
            if (op->getOperator() == clang::OO_Pipe) { return withinNamespace(op->getDirectCallee()->getDeclContext(), "std::ranges"); }
            if (op->getOperator() != clang::OO_Call) { return false; }
            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(op->getArg(0)->IgnoreParenImpCasts());
            if (ref == nullptr) { return false; }
            const auto* variable = llvm::dyn_cast<clang::VarDecl>(ref->getDecl());
            if (variable == nullptr) { return false; }
            const auto name = variable->getName();
            const auto* scope = variable->getDeclContext();
            if (inNamespace(scope, "std::ranges")) {
                return oneOf(name, {
                    "find", "find_if", "count", "count_if", "contains",
                    "any_of", "all_of", "none_of", "equal", "lexicographical_compare",
                    "min", "max", "min_element", "max_element", "distance",
                    "size", "empty", "begin", "end", "is_sorted",
                });
            }
            if (inNamespace(scope, "std::ranges::views") || inNamespace(scope, "std::views")) {
                return oneOf(name, {
                    "filter", "transform", "take", "drop", "reverse",
                    "join", "keys", "values", "elements", "all",
                    "take_while", "drop_while",
                });
            }
            return false;
        }

        [[nodiscard]] bool isReadOnlyCall(const clang::CallExpr* call) {
            const auto* callee = call->getDirectCallee();
            if (callee == nullptr) { return false; }
            const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(callee);
            if (method != nullptr && method->isConst() && method->getParent()->getQualifiedNameAsString() == "akkaradb::Ref") {
                const auto name = method->getNameAsString();
                return name == "operator->" || name == "operator*" || name == "value" || name == "id" || name == "rowId";
            }
            if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(call)) {
                if (isRangeOperation(op)) { return true; }
                const bool libraryIterator = callee->getASTContext().getSourceManager().isInSystemHeader(callee->getLocation()) &&
                    std::any_of(op->arg_begin(), op->arg_end(), [](const auto* arg) { return isLibraryIterator(arg->getType()); });
                if (method != nullptr && (!method->isConst() ||
                    (!isStandardRecord(method->getParent()) && !libraryIterator))) { return false; }
                if (!callee->isInStdNamespace() && !libraryIterator) { return false; }
                switch (op->getOperator()) {
                    case clang::OO_EqualEqual: case clang::OO_ExclaimEqual: case clang::OO_Less: case clang::OO_LessEqual:
                    case clang::OO_Greater: case clang::OO_GreaterEqual: case clang::OO_Spaceship:
                    case clang::OO_Star: case clang::OO_Arrow: case clang::OO_Subscript:
                    case clang::OO_Plus: case clang::OO_Minus: return true;
                    default: return false;
                }
            }
            if (method != nullptr) {
                if (!method->isConst()) { return false; }
                const auto name = method->getNameAsString();
                if (!isStandardRecord(method->getParent())) { return false; }
                if (const auto* conversion = llvm::dyn_cast<clang::CXXConversionDecl>(method)) {
                    return conversion->getConversionType()->isBooleanType() ||
                        isStandardString(conversion->getConversionType()->getAsCXXRecordDecl());
                }
                return oneOf(name, {
                    "starts_with", "ends_with", "contains", "size", "length",
                    "empty", "find", "rfind", "compare", "substr",
                    "find_first_of", "find_first_not_of", "find_last_of", "find_last_not_of",
                    "at", "front", "back", "data", "count",
                    "begin", "end", "cbegin", "cend", "rbegin", "rend",
                    "crbegin", "crend", "lower_bound", "upper_bound", "equal_range",
                    "has_value", "value", "value_or", "index", "valueless_by_exception",
                });
            }

            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(call->getCallee()->IgnoreParenImpCasts());
            if (!inNamespace(callee->getDeclContext(), "std")) {
                if (ref == nullptr) { return false; }
                if (!inNamespace(ref->getFoundDecl()->getDeclContext(), "std")) {
                    const auto qualifier = ref->getQualifierLoc().getSourceRange();
                    const auto& ast = callee->getASTContext();
                    auto spelling = clang::Lexer::getSourceText(clang::CharSourceRange::getTokenRange(qualifier),
                        ast.getSourceManager(), ast.getLangOpts()).trim();
                    // Some standard math overloads resolve to declarations in the C headers.
                    if (!ast.getSourceManager().isInSystemHeader(callee->getLocation()) ||
                        (spelling != "std::" && spelling != "::std::")) { return false; }
                }
            }
            return oneOf(callee->getNameAsString(), {
                "get", "get_if", "holds_alternative", "visit", "apply",
                "size", "ssize", "empty", "begin", "end",
                "cbegin", "cend", "data", "min", "max",
                "clamp", "minmax", "abs", "fabs", "sqrt",
                "cbrt", "pow", "hypot", "exp", "exp2",
                "expm1", "log", "log2", "log10", "log1p",
                "sin", "cos", "tan", "asin", "acos",
                "atan", "atan2", "sinh", "cosh", "tanh",
                "floor", "ceil", "round", "trunc", "fmod",
                "remainder", "copysign", "isnan", "isfinite", "isinf",
                "isnormal", "signbit", "fpclassify", "lerp", "midpoint",
                "cmp_equal", "cmp_not_equal", "cmp_less", "cmp_less_equal", "cmp_greater", "cmp_greater_equal",
                "all_of", "any_of", "none_of", "find", "find_if",
                "count", "count_if", "equal", "distance", "is_sorted",
                "accumulate", "reduce", "gcd", "lcm", "in_range",
            });
        }

        [[nodiscard]] bool isReadOnly(const clang::Expr* expr, const clang::ASTContext& ast) {
            if (expr->containsErrors() || expr->getType().isVolatileQualified()) { return false; }
            if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) { return !binary->isAssignmentOp(); }
            if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expr)) { return !unary->isIncrementDecrementOp(); }
            if (const auto* ctor = llvm::dyn_cast<clang::CXXConstructExpr>(expr)) {
                const auto* constructor = ctor->getConstructor();
                return constructor->isTrivial() || isStandardRecord(constructor->getParent()) ||
                    isStandardCharacterAllocator(constructor->getParent());
            }
            if (const auto* temporary = llvm::dyn_cast<clang::CXXBindTemporaryExpr>(expr)) {
                const auto* destructor = temporary->getTemporary()->getDestructor();
                return destructor->isTrivial() || isStandardRecord(destructor->getParent()) ||
                    isStandardCharacterAllocator(destructor->getParent());
            }
            if (llvm::isa<clang::CastExpr, clang::ParenExpr, clang::MemberExpr, clang::AbstractConditionalOperator,
                    clang::ArraySubscriptExpr, clang::CXXRewrittenBinaryOperator, clang::ExprWithCleanups,
                    clang::MaterializeTemporaryExpr, clang::InitListExpr, clang::CXXDefaultArgExpr>(expr)) { return true; }
            return !expr->HasSideEffects(ast);
        }

        [[nodiscard]] const clang::Expr* returnedExpression(const clang::Stmt* statement) {
            const auto* body = llvm::dyn_cast_or_null<clang::CompoundStmt>(statement);
            const auto* stmt = body != nullptr && body->size() == 1 ?
                llvm::dyn_cast<clang::ReturnStmt>(body->body_front()) : nullptr;
            return stmt == nullptr ? nullptr : stmt->getRetValue();
        }

        [[nodiscard]] bool unknownCallable(const clang::Expr* expr, const clang::ASTContext& ast) {
            expr = expr->IgnoreUnlessSpelledInSource();
            if (llvm::isa<clang::LambdaExpr>(expr)) { return false; }
            const auto type = expr->getType();
            if (type->isFunctionType() || type->isFunctionPointerType() || type->isMemberFunctionPointerType()) { return true; }
            const auto* record = type->getAsCXXRecordDecl();
            if (record == nullptr) { return false; }
            const auto* definition = record->getDefinition();
            if (definition == nullptr) { return false; }
            if (withinNamespace(record->getDeclContext(), "std::ranges")) { return false; }
            if (inNamespace(record->getDeclContext(), "std") && record->getIdentifier() != nullptr) {
                if (oneOf(record->getName(), {
                    "identity", "less", "less_equal", "greater", "greater_equal",
                    "equal_to", "not_equal_to", "plus", "minus", "multiplies",
                })) { return false; }
            }
            if (definition->isLambda()) { return true; }
            return !definition->lookup(ast.DeclarationNames.getCXXOperatorName(clang::OO_Call)).empty();
        }

        class PredicateValidation {
            public:
                explicit PredicateValidation(const clang::ASTContext& ast) : ast_{ast} {}

                [[nodiscard]] const clang::Expr* unsupportedEffect(const clang::Expr* expr) {
                    bool reachesStd = false;
                    return unsupportedEffect(expr, reachesStd);
                }

            private:
                [[nodiscard]] static const clang::FunctionDecl* namedFunction(const clang::Expr* argument) {
                    argument = argument->IgnoreParenImpCasts();
                    if (const auto* address = llvm::dyn_cast<clang::UnaryOperator>(argument)) {
                        if (address->getOpcode() != clang::UO_AddrOf) { return nullptr; }
                        argument = address->getSubExpr()->IgnoreParenImpCasts();
                    }
                    const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(argument);
                    return ref == nullptr ? nullptr : llvm::dyn_cast<clang::FunctionDecl>(ref->getDecl());
                }

                [[nodiscard]] bool standardDerived(const clang::FunctionDecl* function) {
                    if (function == nullptr || function->isVariadic()) { return false; }
                    if (const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(function)) {
                        if (method->isVirtual() || (!method->isStatic() && !method->isConst())) { return false; }
                    }

                    const clang::FunctionDecl* definition = nullptr;
                    const auto* body = function->getBody(definition);
                    if (body == nullptr || ast_.getSourceManager().isInSystemHeader(definition->getLocation())) { return false; }

                    if (verified_.contains(definition)) { return true; }
                    if (!active_.insert(definition).second) { return false; }
                    bool reachesStd = false;
                    const bool accepted = readOnlyStmt(body, reachesStd) && reachesStd;
                    active_.erase(definition);
                    if (accepted) { verified_.insert(definition); }
                    return accepted;
                }

                [[nodiscard]] bool readOnlyStmt(const clang::Stmt* stmt, bool& reachesStd) {
                    if (const auto* block = llvm::dyn_cast<clang::CompoundStmt>(stmt)) {
                        return std::all_of(block->body_begin(), block->body_end(), [&](const auto* child) {
                            return readOnlyStmt(child, reachesStd);
                        });
                    }
                    if (const auto* result = llvm::dyn_cast<clang::ReturnStmt>(stmt)) {
                        return result->getRetValue() != nullptr && unsupportedEffect(result->getRetValue(), reachesStd) == nullptr;
                    }
                    if (const auto* declaration = llvm::dyn_cast<clang::DeclStmt>(stmt)) {
                        for (const auto* decl : declaration->decls()) {
                            const auto* variable = llvm::dyn_cast<clang::VarDecl>(decl);
                            if (variable == nullptr || !variable->hasLocalStorage() || !variable->hasInit()) { return false; }
                            const auto type = variable->getType();
                            const auto valueType = type.getNonReferenceType();
                            if (!valueType.isConstQualified() || unsupportedEffect(variable->getInit(), reachesStd) != nullptr) { return false; }
                            if (const auto* record = type->getAsCXXRecordDecl()) {
                                if (!record->hasTrivialDestructor() && !isStandardRecord(record)) { return false; }
                            }
                        }
                        return true;
                    }
                    if (const auto* branch = llvm::dyn_cast<clang::IfStmt>(stmt)) {
                        return branch->getInit() == nullptr && branch->getConditionVariable() == nullptr &&
                            unsupportedEffect(branch->getCond(), reachesStd) == nullptr &&
                            readOnlyStmt(branch->getThen(), reachesStd) &&
                            (branch->getElse() == nullptr || readOnlyStmt(branch->getElse(), reachesStd));
                    }
                    return false;
                }

                [[nodiscard]] const clang::Expr* unsupportedEffect(const clang::Expr* expr, bool& reachesStd) {
                    if (const auto* callback = llvm::dyn_cast<clang::LambdaExpr>(expr)) {
                        if (callback->isMutable()) { return expr; }
                        // A generic callback's instantiated body exposes overloaded operators and dependent calls.
                        bool checkedSpecialization = false;
                        const auto* function = callback->getCallOperator()->getDescribedFunctionTemplate();
                        if (function != nullptr) {
                            for (const auto* specialization : function->specializations()) {
                                const auto* result = returnedExpression(specialization->getBody());
                                if (result == nullptr || unsupportedEffect(result, reachesStd) != nullptr) { return expr; }
                                checkedSpecialization = true;
                            }
                        }
                        if (!checkedSpecialization) {
                            const auto* result = returnedExpression(callback->getBody());
                            if (result == nullptr || unsupportedEffect(result, reachesStd) != nullptr) { return expr; }
                        }
                        for (const auto* init : callback->capture_inits()) {
                            if (init != nullptr && unsupportedEffect(init, reachesStd) != nullptr) { return expr; }
                        }
                        return nullptr;
                    }
                    if (expr->containsErrors() || expr->getType().isVolatileQualified()) { return expr; }
                    if (const auto* call = llvm::dyn_cast<clang::CallExpr>(expr)) {
                        const auto* callee = call->getDirectCallee();
                        if (isReadOnlyCall(call)) {
                            reachesStd |= ast_.getSourceManager().isInSystemHeader(callee->getLocation());
                        }
                        else if (standardDerived(callee)) { reachesStd = true; }
                        else { return expr; }

                        auto args = llvm::ArrayRef(call->getArgs(), call->getNumArgs());
                        if (llvm::isa<clang::CXXOperatorCallExpr>(call)) {
                            if (const auto* method = llvm::dyn_cast_or_null<clang::CXXMethodDecl>(callee); method != nullptr && !method->isStatic()) {
                                args = args.drop_front();
                            }
                        }
                        for (const auto* arg : args) {
                            if (!unknownCallable(arg, ast_)) { continue; }
                            if (!standardDerived(namedFunction(arg))) { return arg; }
                            reachesStd = true;
                        }
                    }
                    else if (!isReadOnly(expr, ast_)) { return expr; }
                    if (llvm::isa<clang::CXXNoexceptExpr, clang::UnaryExprOrTypeTraitExpr>(expr)) { return nullptr; }
                    if (const auto* arg = llvm::dyn_cast<clang::CXXDefaultArgExpr>(expr)) {
                        return unsupportedEffect(arg->getExpr(), reachesStd) ? arg : nullptr;
                    }
                    for (const auto* child : expr->children()) {
                        if (child == nullptr) { continue; }
                        const auto* subExpr = llvm::dyn_cast<clang::Expr>(child);
                        if (subExpr == nullptr) { return expr; }
                        if (const auto* effect = unsupportedEffect(subExpr, reachesStd)) { return effect; }
                    }
                    return nullptr;
                }

                const clang::ASTContext& ast_;
                std::unordered_set<const clang::FunctionDecl*> active_;
                std::unordered_set<const clang::FunctionDecl*> verified_;
        };

        class RawLambda {
            public:
                RawLambda(const clang::ASTContext& ast, const clang::LambdaExpr& lambda)
                    : ast_{ast}, lambda_{lambda}, parameter_{lambda.getCallOperator()->getParamDecl(0)} {}

                [[nodiscard]] bool analyze(const clang::Expr* predicate) {
                    const auto* op = lambda_.getCallOperator();
                    const auto* qualifiedType = op->getType()->getAs<clang::FunctionProtoType>();
                    if (op->isConsteval() || (!op->getReturnType()->isArithmeticType() && !op->getReturnType()->isEnumeralType())) { return false; }
                    if (qualifiedType->hasExceptionSpec() || lambda_.isGenericLambda() || parameter_->getIdentifier() == nullptr ||
                        !parameter_->getType()->isLValueReferenceType()) { return false; }

                    const auto type = parameter_->getType()->getPointeeType();
                    entity_ = type->getAsCXXRecordDecl();
                    if (!type.isConstQualified() || type.isVolatileQualified() || entity_ == nullptr ||
                        !entity_->isAggregate() || entity_->isUnion() || entity_->getNumBases() != 0 ||
                        entity_->getIdentifier() == nullptr) { return false; }

                    for (const auto& capture : lambda_.captures()) {
                        if (!capture.capturesVariable()) { return false; }
                        if (capture.getCaptureKind() == clang::LCK_ByRef) { hasReferenceCapture_ = true; }
                    }

                    const auto range = fileRange(lambda_.getSourceRange());
                    const auto parameterRange = fileRange(parameter_->getSourceRange());
                    if (range.isInvalid() || parameterRange.isInvalid() ||
                        lambda_.getBody()->getBeginLoc().isMacroID()) { return false; }
                    range_ = range;
                    if (!addEdit(parameterRange, "const auto& " + parameter_->getNameAsString()) ||
                        !collect(predicate) || fields_.empty()) { return false; }
                    RemainingRowUses rowUses{*parameter_, rewrittenUses_};
                    if (!rowUses.TraverseStmt(const_cast<clang::Expr*>(predicate))) { return false; }

                    // Recover the type as spelled so local types and aliases stay in scope.
                    const auto* typeInfo = parameter_->getTypeSourceInfo();
                    const auto refLoc = typeInfo->getTypeLoc().getAs<clang::LValueReferenceTypeLoc>();
                    if (!refLoc) { return false; }
                    const auto typeRange = fileRange(refLoc.getPointeeLoc().getSourceRange());
                    if (typeRange.isInvalid()) { return false; }
                    const auto entityText = clang::Lexer::getSourceText(typeRange, ast_.getSourceManager(), ast_.getLangOpts());
                    if (entityText.empty()) { return false; }
                    const std::string entityType = "::std::remove_cv_t<" + entityText.str() + ">";
                    guardsOnly_ = !hasReferenceCapture_ && collectIndexGuards(predicate);
                    prefix_ = "::akkaradb::query::detail::";
                    prefix_ += indexBounds_.empty() ? "makeAotPredicate<" : "makeIndexedAotPredicate<";
                    prefix_ += entityType + ">(";
                    if (!indexBounds_.empty()) {
                        indexCode_ = " if constexpr (::akkaradb::query::detail::isIndexProbe<decltype(" +
                            parameter_->getNameAsString() + ")>) { return ::std::tuple{";
                        size_t activeUnion = 0;
                        for (const auto& bound : indexBounds_) {
                            if (activeUnion != bound.unionGroup) {
                                if (activeUnion != 0) { indexCode_.back() = ')'; indexCode_ += ','; }
                                activeUnion = bound.unionGroup;
                                if (activeUnion != 0) { indexCode_ += "::akkaradb::query::detail::makeIndexUnion("; }
                            }
                            indexCode_ += "::akkaradb::query::detail::makeIndexBound<&" + entityType + "::" + bound.field +
                                ">(::akkaradb::query::detail::IndexOp::" + bound.op + ", " + bound.value + "),";
                        }
                        if (activeUnion != 0) { indexCode_.back() = ')'; indexCode_ += ','; }
                        indexCode_ += "}; } else { ";
                    }
                    return true;
                }

                bool apply(clang::Rewriter& rewriter) const {
                    // Keep capture initializers intact. They may contain their own queries.
                    for (const auto& edit : edits_) {
                        if (rewriter.ReplaceText(edit.range, edit.text)) { return false; }
                    }
                    std::string declarations = indexCode_;
                    for (const auto* field : fields_) {
                        declarations += " auto " + slotName(*field) + " = ::akkaradb::query::detail::makeAotField<" +
                            std::to_string(field->getFieldIndex()) + ">(" + parameter_->getNameAsString() +
                            ", [](const auto& entity) -> decltype(auto) { return (entity." + field->getNameAsString() + "); }); ";
                    }
                    if (!indexCode_.empty() && rewriter.InsertTextBefore(lambda_.getBody()->getEndLoc(), " } ")) { return false; }
                    const char* suffix = indexCode_.empty() ? ")" : guardsOnly_ ? ", true)" : ", false)";
                    return !rewriter.InsertTextAfterToken(lambda_.getBody()->getBeginLoc(), declarations) &&
                        !rewriter.InsertTextBefore(range_.getBegin(), prefix_) &&
                        !rewriter.InsertTextBefore(range_.getEnd(), suffix);
                }

            private:
                class RemainingRowUses final : public clang::RecursiveASTVisitor<RemainingRowUses> {
                    public:
                        RemainingRowUses(const clang::ParmVarDecl& parameter, const std::unordered_set<unsigned>& rewritten)
                            : parameter_{parameter}, rewritten_{rewritten} {}

                        bool VisitDeclRefExpr(clang::DeclRefExpr* ref) {
                            return ref->getDecl() != &parameter_ || rewritten_.contains(ref->getLocation().getRawEncoding());
                        }

                    private:
                        const clang::ParmVarDecl& parameter_;
                        const std::unordered_set<unsigned>& rewritten_;
                };

                struct Edit {
                    clang::CharSourceRange range;
                    std::string text;
                };

                [[nodiscard]] clang::CharSourceRange fileRange(clang::SourceRange range) const {
                    if (range.getBegin().isMacroID() || range.getEnd().isMacroID()) { return {}; }
                    return clang::Lexer::makeFileCharRange(clang::CharSourceRange::getTokenRange(range),
                        ast_.getSourceManager(), ast_.getLangOpts());
                }

                bool addEdit(clang::CharSourceRange range, std::string text) {
                    if (range.isInvalid()) { return false; }
                    const auto& sm = ast_.getSourceManager();
                    const auto [file, start] = sm.getDecomposedLoc(range.getBegin());
                    const auto [endFile, end] = sm.getDecomposedLoc(range.getEnd());
                    const auto [lambdaFile, lambdaStart] = sm.getDecomposedLoc(range_.getBegin());
                    if (file != lambdaFile || endFile != file || start < lambdaStart ||
                        end > sm.getFileOffset(range_.getEnd())) { return false; }
                    for (const auto& edit : edits_) {
                        if (edit.range.getBegin() == range.getBegin() && edit.range.getEnd() == range.getEnd()) {
                            return edit.text == text;
                        }
                    }
                    edits_.push_back({range, std::move(text)});
                    return true;
                }

                struct IndexBoundSource {
                    std::string field;
                    std::string op;
                    std::string value;
                    size_t unionGroup = 0;
                };

                [[nodiscard]] const clang::FieldDecl* directField(const clang::Expr* expr) const {
                    const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr->IgnoreParenImpCasts());
                    if (member == nullptr || member->isArrow()) { return nullptr; }
                    const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(member->getBase()->IgnoreParenImpCasts());
                    if (base == nullptr || base->getDecl() != parameter_) { return nullptr; }
                    return llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                }

                [[nodiscard]] static bool narrowString(clang::QualType type) {
                    const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
                    return isStandardString(spec) && spec->getName() == "basic_string" && spec->getTemplateArgs().get(0).getAsType()->isCharType();
                }

                [[nodiscard]] bool ownedCapture(const clang::Expr* expr) const {
                    const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr);
                    return ref != nullptr && std::any_of(lambda_.capture_begin(), lambda_.capture_end(), [&](const auto& capture) {
                        return capture.getCaptureKind() == clang::LCK_ByCopy && capture.capturesVariable() &&
                            capture.getCapturedVar() == ref->getDecl();
                    });
                }

                bool addIndexBound(const clang::FieldDecl& field, llvm::StringRef op, const clang::Expr* limit) {
                    limit = limit->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    const auto fieldType = field.getType();
                    if (fieldType->isIntegerType()) {
                        if (!limit->getType()->isIntegerType() ||
                            (!ownedCapture(limit) && !limit->getIntegerConstantExpr(ast_))) { return false; }
                    }
                    else {
                        if (!narrowString(fieldType)) { return false; }
                        if (const auto* literal = llvm::dyn_cast<clang::StringLiteral>(limit)) {
                            if (!literal->isOrdinary()) { return false; }
                        }
                        else if (!ownedCapture(limit) || !narrowString(limit->getType())) { return false; }
                    }
                    const auto range = fileRange(limit->getSourceRange());
                    if (range.isInvalid()) { return false; }
                    const auto text = clang::Lexer::getSourceText(range, ast_.getSourceManager(), ast_.getLangOpts());
                    if (text.empty()) { return false; }
                    indexBounds_.push_back({field.getNameAsString(), op.str(), text.str()});
                    return true;
                }

                bool integralGuard(const clang::BinaryOperator& op, const clang::Expr* member, const clang::Expr* value, bool reversed) {
                    const auto* field = directField(member);
                    if (field == nullptr || !field->getType()->isIntegerType() || !member->getType()->isIntegerType()) { return false; }
                    // The comparison must preserve the order of every stored field value after promotions.
                    if ((field->getType()->isSignedIntegerType() && !member->getType()->isSignedIntegerType()) ||
                        ast_.getIntWidth(field->getType()) > ast_.getIntWidth(member->getType())) { return false; }
                    switch (op.getOpcode()) {
                        case clang::BO_EQ: return addIndexBound(*field, "equal", value);
                        case clang::BO_LT: return addIndexBound(*field, reversed ? "greater" : "less", value);
                        case clang::BO_LE: return addIndexBound(*field, reversed ? "greaterEqual" : "lessEqual", value);
                        case clang::BO_GT: return addIndexBound(*field, reversed ? "less" : "greater", value);
                        case clang::BO_GE: return addIndexBound(*field, reversed ? "lessEqual" : "greaterEqual", value);
                        default: return false;
                    }
                }

                bool collectUnionTerms(const clang::Expr* expr) {
                    expr = expr->IgnoreParenImpCasts();
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr);
                        binary != nullptr && binary->getOpcode() == clang::BO_LOr) {
                        return collectUnionTerms(binary->getLHS()) && collectUnionTerms(binary->getRHS());
                    }
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr);
                        binary != nullptr && binary->getOpcode() != clang::BO_EQ) { return false; }
                    const auto start = indexBounds_.size();
                    return collectIndexGuards(expr) && indexBounds_.size() == start + 1 && indexBounds_.back().op == "equal";
                }

                bool collectIndexGuards(const clang::Expr* expr) {
                    expr = expr->IgnoreParenImpCasts();
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) {
                        if (binary->getOpcode() == clang::BO_LAnd) {
                            // A later guard cannot skip an earlier predicate that may throw.
                            return collectIndexGuards(binary->getLHS()) && collectIndexGuards(binary->getRHS());
                        }
                        if (binary->getOpcode() == clang::BO_LOr) {
                            const auto start = indexBounds_.size();
                            if (!collectUnionTerms(binary->getLHS()) || !collectUnionTerms(binary->getRHS()) ||
                                indexBounds_.size() - start > 32) {
                                indexBounds_.resize(start);
                                return false;
                            }
                            for (size_t i = start; i < indexBounds_.size(); ++i) { indexBounds_[i].unionGroup = start + 1; }
                            return true;
                        }
                        return integralGuard(*binary, binary->getLHS(), binary->getRHS(), false) ||
                            integralGuard(*binary, binary->getRHS(), binary->getLHS(), true);
                    }
                    if (const auto* rewritten = llvm::dyn_cast<clang::CXXRewrittenBinaryOperator>(expr)) {
                        if (rewritten->getOperator() == clang::BO_EQ) {
                            return collectIndexGuards(rewritten->getSemanticForm());
                        }
                    }
                    if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expr)) {
                        if (op->getOperator() == clang::OO_EqualEqual && op->getNumArgs() == 2 &&
                            op->getDirectCallee() != nullptr && op->getDirectCallee()->isInStdNamespace()) {
                            for (unsigned side = 0; side < 2; ++side) {
                                const auto* field = directField(op->getArg(side));
                                if (field != nullptr && narrowString(field->getType()) &&
                                    addIndexBound(*field, "equal", op->getArg(1 - side))) { return true; }
                            }
                        }
                    }
                    if (const auto* call = llvm::dyn_cast<clang::CXXMemberCallExpr>(expr)) {
                        if (call->getMethodDecl() != nullptr && call->getMethodDecl()->getNameAsString() == "starts_with" &&
                            call->getNumArgs() == 1) {
                            const auto* field = directField(call->getImplicitObjectArgument());
                            if (field != nullptr && narrowString(field->getType())) {
                                return addIndexBound(*field, "prefix", call->getArg(0));
                            }
                        }
                    }
                    return false;
                }

                [[nodiscard]] static std::string slotName(const clang::FieldDecl& field) {
                    return "__akkara_aot_field_" + std::to_string(field.getFieldIndex());
                }

                [[nodiscard]] bool referencesParameter(const clang::Stmt* stmt) const {
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(stmt)) { return ref->getDecl() == parameter_; }
                    if (const auto* callback = llvm::dyn_cast<clang::LambdaExpr>(stmt)) {
                        for (const auto& capture : callback->captures()) {
                            if (capture.capturesVariable() && capture.getCapturedVar() == parameter_) { return true; }
                        }
                    }
                    for (const auto* child : stmt->children()) {
                        if (child != nullptr && referencesParameter(child)) { return true; }
                    }
                    return false;
                }

                bool rewriteField(const clang::MemberExpr& member, std::string_view suffix) {
                    const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(member.getBase()->IgnoreParenImpCasts());
                    const auto* field = llvm::dyn_cast<clang::FieldDecl>(member.getMemberDecl());
                    if (member.isArrow() || base == nullptr || base->getDecl() != parameter_ ||
                        field == nullptr || field->isBitField() || field->isMutable() ||
                        field->getType()->isReferenceType() || field->getType().isVolatileQualified() ||
                        field->getParent()->getCanonicalDecl() != entity_->getCanonicalDecl() ||
                        !canReadField(field->getType())) { return false; }
                    if (std::find(fields_.begin(), fields_.end(), field) == fields_.end()) { fields_.push_back(field); }
                    rewrittenUses_.insert(base->getLocation().getRawEncoding());
                    return addEdit(fileRange(member.getSourceRange()), slotName(*field) + std::string{suffix});
                }

                [[nodiscard]] std::optional<std::string_view> fieldOperation(const clang::CXXMemberCallExpr& call) const {
                    const auto* method = call.getMethodDecl();
                    const auto* object = call.getImplicitObjectArgument();
                    if (method == nullptr || object == nullptr || directField(object) == nullptr) { return std::nullopt; }
                    const auto name = method->getNameAsString();
                    const auto type = object->getType();
                    if (narrowString(type) &&
                        oneOf(name, {"size", "length", "empty", "starts_with", "ends_with", "find", "rfind"})) {
                        for (const auto* argument : call.arguments()) {
                            if (llvm::isa<clang::CXXDefaultArgExpr>(argument)) { continue; }
                            const auto input = argument->IgnoreUnlessSpelledInSource()->getType();
                            if (!input->isIntegerType() && !input->isPointerType() && !input->isConstantArrayType() &&
                                !isStandardString(input->getAsCXXRecordDecl())) { return std::nullopt; }
                        }
                        return ".stringView()";
                    }
                    if (call.getNumArgs() == 0 && isStandardRecord(method->getParent())) {
                        if (method->getParent()->getName() == "vector" && oneOf(name, {"size", "empty"})) { return ""; }
                        if (method->getParent()->getName() == "optional" && name == "has_value") { return ""; }
                    }
                    return std::nullopt;
                }

                bool collect(const clang::Expr* expr) {
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr)) { return ref->getDecl() != parameter_; }
                    if (llvm::isa<clang::LambdaExpr, clang::CXXNoexceptExpr, clang::UnaryExprOrTypeTraitExpr,
                            clang::CXXTypeidExpr>(expr)) { return !referencesParameter(expr); }
                    if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expr)) {
                        if (unary->getOpcode() == clang::UO_AddrOf) { return !referencesParameter(expr); }
                    }
                    if (const auto* call = llvm::dyn_cast<clang::CXXMemberCallExpr>(expr)) {
                        if (const auto operation = fieldOperation(*call)) {
                            const auto* member = llvm::cast<clang::MemberExpr>(call->getImplicitObjectArgument()->IgnoreParenImpCasts());
                            return rewriteField(*member, *operation) &&
                                std::all_of(call->arg_begin(), call->arg_end(), [&](const auto* arg) { return collect(arg); });
                        }
                    }
                    if (const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr)) {
                        const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(member->getBase()->IgnoreParenImpCasts());
                        if (base != nullptr && base->getDecl() == parameter_) { return rewriteField(*member, ".get()"); }
                    }
                    for (const auto* child : expr->children()) {
                        if (child == nullptr) { continue; }
                        const auto* subExpr = llvm::dyn_cast<clang::Expr>(child);
                        if (subExpr == nullptr || !collect(subExpr)) { return false; }
                    }
                    return true;
                }

                const clang::ASTContext& ast_;
                const clang::LambdaExpr& lambda_;
                const clang::ParmVarDecl* parameter_;
                const clang::CXXRecordDecl* entity_ = nullptr;
                clang::CharSourceRange range_;
                std::vector<const clang::FieldDecl*> fields_;
                std::unordered_set<unsigned> rewrittenUses_;
                std::vector<Edit> edits_;
                std::string prefix_;
                std::string indexCode_;
                std::vector<IndexBoundSource> indexBounds_;
                bool guardsOnly_ = false;
                bool hasReferenceCapture_ = false;
        };

        class QueryCallVisitor final : public clang::RecursiveASTVisitor<QueryCallVisitor> {
            public:
                QueryCallVisitor(clang::ASTContext& context, clang::Rewriter* rewriter, bool dump)
                    : context_{context}, rewriter_{rewriter}, dump_{dump} {}

                bool VisitCXXMemberCallExpr(clang::CXXMemberCallExpr* call) {
                    const auto* method = call->getMethodDecl();
                    if ((!rewriter_ && !dump_) || method == nullptr || call->getNumArgs() != 1) { return true; }
                    const auto name = method->getNameAsString();
                    const auto* owner = method->getParent();
                    const auto* table = name == "query" ? owner :
                        (name == "where" && oneOf(owner->getName(), {"QueryView", "BasicQueryView"}) ?
                            llvm::dyn_cast<clang::CXXRecordDecl>(owner->getDeclContext()) : nullptr);
                    if (table == nullptr || table->getName() != "PackedTable") { return true; }
                    const auto* ns = llvm::dyn_cast<clang::NamespaceDecl>(table->getDeclContext());
                    if (ns == nullptr || ns->getQualifiedNameAsString() != "akkaradb") { return true; }

                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call->getArg(0)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (lambda == nullptr || lambda->getCallOperator()->getNumParams() != 1 ||
                        !visited_.insert(lambda->getBeginLoc().getRawEncoding()).second) { return true; }
                    const auto* ret = returnedExpression(lambda->getBody());
                    if (ret == nullptr) {
                        diagnose(lambda->getBeginLoc(), "body must contain exactly one return expression");
                        return true;
                    }
                    if (const auto* effect = PredicateValidation{context_}.unsupportedEffect(ret)) {
                        diagnose(effect->getExprLoc(), "predicate must be read-only; mutation and unrecognized calls are unsupported");
                        return true;
                    }

                    RawLambda lowering{context_, *lambda};
                    const bool generated = lowering.analyze(ret);
                    if (dump_) { llvm::errs() << "[akkara-query] " << (generated ? "aot_raw" : "aot_decoded") << '\n'; }
                    if (rewriter_ != nullptr && generated) {
                        if (!lowering.apply(*rewriter_)) {
                            diagnose(lambda->getBeginLoc(), "could not rewrite Raw predicate");
                        }
                        else { ++rewriteCount_; }
                    }
                    return true;
                }

                [[nodiscard]] size_t rewriteCount() const noexcept { return rewriteCount_; }

            private:
                void diagnose(clang::SourceLocation where, const char* message) {
                    auto& diagnostics = context_.getDiagnostics();
                    const auto id = diagnostics.getCustomDiagID(clang::DiagnosticsEngine::Error, "AkkaraDB query %0");
                    diagnostics.Report(where, id) << message;
                }

                clang::ASTContext& context_;
                clang::Rewriter* rewriter_;
                bool dump_;
                size_t rewriteCount_ = 0;
                std::unordered_set<unsigned> visited_;
        };

        class AkkaraQueryConsumer final : public clang::ASTConsumer {
            public:
                AkkaraQueryConsumer(
                    clang::CompilerInstance& compiler,
                    bool dump,
                    bool rewrite,
                    bool rewriteInPlace,
                    std::string rewriteOutput
                )
                    : rewriter_{compiler.getSourceManager(), compiler.getLangOpts()},
                      dump_{dump},
                      rewrite_{rewrite},
                      rewriteInPlace_{rewriteInPlace},
                      rewriteOutput_{std::move(rewriteOutput)} {}

                void HandleTranslationUnit(clang::ASTContext& context) override {
                    QueryCallVisitor visitor{context, rewrite_ ? &rewriter_ : nullptr, dump_};
                    visitor.TraverseDecl(context.getTranslationUnitDecl());
                    if (!rewrite_ || context.getDiagnostics().hasErrorOccurred()) { return; }
                    if (rewriteInPlace_) { overwriteChangedFiles(visitor.rewriteCount()); }
                    else { writeRewrittenMainFile(context, visitor.rewriteCount()); }
                }

            private:
                void overwriteChangedFiles(size_t rewriteCount) {
                    if (rewriter_.overwriteChangedFiles()) {
                        llvm::errs() << "[akkara-query] failed to overwrite rewritten source files\n";
                        return;
                    }
                    llvm::errs() << "[akkara-query] overwrote " << rewriteCount << " rewrite(s) in place\n";
                }

                void writeRewrittenMainFile(clang::ASTContext& context, size_t rewriteCount) {
                    if (rewriteOutput_.empty()) {
                        llvm::errs() << "[akkara-query] rewrite requested but rewrite-output=<path> was not provided\n";
                        return;
                    }

                    std::error_code error;
                    llvm::raw_fd_ostream out{rewriteOutput_, error, llvm::sys::fs::OF_Text};
                    if (error) {
                        llvm::errs() << "[akkara-query] cannot open rewrite output `" << rewriteOutput_ << "`: " << error.message() << '\n';
                        return;
                    }

                    const clang::FileID mainFile = context.getSourceManager().getMainFileID();
                    rewriter_.getEditBuffer(mainFile).write(out);
                    llvm::errs() << "[akkara-query] wrote " << rewriteCount << " rewrite(s) to " << rewriteOutput_ << '\n';
                }

                clang::Rewriter rewriter_;
                bool dump_;
                bool rewrite_;
                bool rewriteInPlace_;
                std::string rewriteOutput_;
        };

        class AkkaraQueryAction final : public clang::PluginASTAction {
            public:
                std::unique_ptr<clang::ASTConsumer> CreateASTConsumer(clang::CompilerInstance& compiler, llvm::StringRef) override {
                    return std::make_unique<AkkaraQueryConsumer>(compiler, dump_, rewrite_, rewriteInPlace_, rewriteOutput_);
                }

                bool ParseArgs(const clang::CompilerInstance&, const std::vector<std::string>& args) override {
                    for (const auto& arg : args) {
                        if (arg == "dump" || arg == "-dump") {
                            dump_ = true;
                            continue;
                        }
                        if (arg == "rewrite" || arg == "-rewrite") {
                            rewrite_ = true;
                            continue;
                        }
                        if (arg == "rewrite-in-place" || arg == "-rewrite-in-place") {
                            rewriteInPlace_ = true;
                            continue;
                        }
                        if (llvm::StringRef argRef{arg}; argRef.starts_with("rewrite-output=") || argRef.starts_with("-rewrite-output=")) {
                            const auto split = argRef.split('=');
                            rewriteOutput_ = split.second.str();
                            continue;
                        }
                        if (arg == "help" || arg == "-help" || arg == "--help") {
                            printHelp();
                            continue;
                        }

                        llvm::errs() << "akkara-query: unknown argument `" << arg << "`\n";
                        printHelp();
                        return false;
                    }
                    return true;
                }

                clang::PluginASTAction::ActionType getActionType() override { return clang::PluginASTAction::AddAfterMainAction; }

            private:
                static void printHelp() {
                    llvm::errs() << "akkara-query plugin arguments:\n" <<
                        "  dump                  Print the chosen predicate evaluation mode.\n" <<
                        "  rewrite               Rewrite supported query/where lambdas in a sidecar source file.\n" <<
                        "  rewrite-in-place      Overwrite changed source files in place; intended only for copied work trees.\n" <<
                        "  rewrite-output=<path> Output path for rewrite mode.\n" << "  help                  Print this help text.\n";
                }

                bool dump_ = false;
                bool rewrite_ = false;
                bool rewriteInPlace_ = false;
                std::string rewriteOutput_;
        };
    } // namespace
} // namespace akkara::query_plugin

static clang::FrontendPluginRegistry::Add<akkara::query_plugin::AkkaraQueryAction> registerAkkaraQueryPlugin{
    "akkara-query",
    "AkkaraDB Native C++ AOT query rewriter"
};
