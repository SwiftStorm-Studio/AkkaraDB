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
#include <unordered_map>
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
            while (ns != nullptr && ns->isInline()) { ns = llvm::dyn_cast<clang::NamespaceDecl>(ns->getParent()->getRedeclContext()); }
            if (ns == nullptr) { return false; }
            const auto [parent, leaf] = name.rsplit("::");
            return leaf.empty() ? ns->getName() == parent && ns->getParent()->getRedeclContext()->isTranslationUnit() :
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

        [[nodiscard]] bool inheritedStandardObserver(const clang::CXXMethodDecl* method, const clang::Expr* object) {
            if (!method || !object || !method->getParent()->getIdentifier() ||
                !method->getParent()->isInStdNamespace()) { return false; }
            const auto* container = object->IgnoreParenImpCasts()->getType()->getAsCXXRecordDecl();
            if (!isStandardRecord(container)) { return false; }
            const auto base = method->getParent()->getName();
            if (container->getName() == "optional") {
                return base == "__optional_storage_base" && method->getIdentifier() && method->getName() == "has_value";
            }
            return oneOf(base, {"_Tree", "_Hash"}) &&
                oneOf(container->getName(), {"map", "unordered_map", "set", "unordered_set"});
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
            const auto* callee = op->getDirectCallee();
            if (!callee) { return false; }
            if (op->getOperator() == clang::OO_Pipe) { return withinNamespace(callee->getDeclContext(), "std::ranges"); }
            if (op->getOperator() != clang::OO_Call || op->getNumArgs() == 0) { return false; }
            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(op->getArg(0)->IgnoreParenImpCasts());
            if (ref == nullptr) { return false; }
            const auto* variable = llvm::dyn_cast<clang::VarDecl>(ref->getDecl());
            if (variable == nullptr) { return false; }
            const auto name = variable->getName();
            const auto* scope = variable->getDeclContext();
            if (inNamespace(scope, "std::ranges")) {
                return oneOf(name, {
                    "find", "find_if", "find_if_not", "count", "count_if", "contains", "contains_subrange", "fold_left",
                    "any_of", "all_of", "none_of", "equal", "lexicographical_compare",
                    "min", "max", "min_element", "max_element", "distance",
                    "size", "empty", "begin", "end", "is_sorted",
                });
            }
            if (inNamespace(scope, "std::ranges::views") || inNamespace(scope, "std::views")) {
                return oneOf(name, {
                    "filter", "transform", "take", "drop", "reverse",
                    "join", "keys", "values", "elements", "all",
                    "take_while", "drop_while", "enumerate", "zip", "zip_transform", "chunk", "slide", "split", "adjacent",
                });
            }
            return false;
        }

        [[nodiscard]] bool isRefObserver(const clang::CXXMethodDecl* method) {
            if (method == nullptr || !method->isConst() || method->isVirtual() ||
                method->getTemplateSpecializationKind() == clang::TSK_ExplicitSpecialization ||
                method->getParent()->getQualifiedNameAsString() != "akkaradb::Ref") { return false; }
            if (const auto* specialization = llvm::dyn_cast<clang::ClassTemplateSpecializationDecl>(method->getParent())) {
                    if (specialization->isExplicitSpecialization() ||
                        llvm::isa<clang::ClassTemplatePartialSpecializationDecl*>(specialization->getSpecializedTemplateOrPartial())) {
                    return false;
                }
            }
            return oneOf(method->getNameAsString(), {"operator->", "operator*", "value", "id", "rowId"});
        }

        [[nodiscard]] bool isRefField(const clang::FunctionDecl* function) {
            if (function == nullptr || function->getIdentifier() == nullptr || function->getName() != "refField" ||
                !inNamespace(function->getDeclContext(), "akkaradb::query") || function->getNumParams() != 1 ||
                function->getTemplateSpecializationKind() == clang::TSK_ExplicitSpecialization) { return false; }
            const auto* arguments = function->getTemplateSpecializationArgs();
            if (!arguments || arguments->size() != 2 || arguments->get(0).getKind() != clang::TemplateArgument::Declaration ||
                !llvm::isa<clang::FieldDecl>(arguments->get(0).getAsDecl())) { return false; }
            const auto parameter = function->getParamDecl(0)->getType();
            const auto target = parameter->getPointeeType();
            const auto* ref = target.isNull() ? nullptr :
                llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(target->getAsCXXRecordDecl());
            return parameter->isLValueReferenceType() && target.isConstQualified() && !target.isVolatileQualified() &&
                ref != nullptr && ref->getQualifiedNameAsString() == "akkaradb::Ref" && !ref->isExplicitSpecialization() &&
                !llvm::isa<clang::ClassTemplatePartialSpecializationDecl*>(ref->getSpecializedTemplateOrPartial());
        }

        [[nodiscard]] bool isReadOnlyCall(const clang::CallExpr* call) {
            const auto* callee = call->getDirectCallee();
            if (callee == nullptr) { return false; }
            const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(callee);
            if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(call)) {
                if (isRangeOperation(op)) { return true; }
                const bool libraryIterator = callee->getASTContext().getSourceManager().isInSystemHeader(callee->getLocation()) &&
                    std::any_of(op->arg_begin(), op->arg_end(), [](const auto* arg) { return isLibraryIterator(arg->getType()); });
                if (method != nullptr && (!method->isConst() ||
                    (!isStandardRecord(method->getParent()) && !libraryIterator))) { return false; }
                if (method == nullptr && !callee->isInStdNamespace() && !libraryIterator) { return false; }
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
                const auto* member = llvm::dyn_cast<clang::CXXMemberCallExpr>(call);
                if (!isStandardRecord(method->getParent()) &&
                    !(member && inheritedStandardObserver(method, member->getImplicitObjectArgument()))) { return false; }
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
                "accumulate", "reduce", "gcd", "lcm", "in_range", "is_constant_evaluated",
            });
        }

        [[nodiscard]] bool isSystemDeclaration(const clang::Decl* decl) {
            return decl->getASTContext().getSourceManager().isInSystemHeader(decl->getLocation());
        }

        [[nodiscard]] bool isDefaultNarrowString(clang::QualType type, bool allowView = false) {
            const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
            if (!isStandardString(spec) || !isSystemDeclaration(spec)) { return false; }
            const auto args = spec->getTemplateArgs().asArray();
            const auto character = args[0].getAsType().getCanonicalType();
            if (!clang::ASTContext::hasSameType(character, spec->getASTContext().CharTy)) { return false; }
            const auto standardPolicy = [&](clang::QualType policyType, llvm::StringRef name) {
                const auto* policy = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(policyType->getAsCXXRecordDecl());
                return policy && policy->getName() == name && policy->isInStdNamespace() && isSystemDeclaration(policy) &&
                    policy->getTemplateArgs().get(0).getAsType().getCanonicalType() == character;
            };
            return standardPolicy(args[1].getAsType(), "char_traits") &&
                (spec->getName() == "basic_string_view" ? allowView : standardPolicy(args[2].getAsType(), "allocator"));
        }

        [[nodiscard]] bool trustedLibraryType(clang::QualType type);

        [[nodiscard]] bool trustedTemplateArgument(const clang::TemplateArgument& arg) {
            if (arg.getKind() == clang::TemplateArgument::Type) { return trustedLibraryType(arg.getAsType()); }
            if (arg.getKind() == clang::TemplateArgument::Pack) {
                return std::all_of(arg.pack_begin(), arg.pack_end(), trustedTemplateArgument);
            }
            return arg.getKind() == clang::TemplateArgument::Integral;
        }

        // A template's implementation can implicitly call element operations and policy objects.
        [[nodiscard]] bool trustedLibraryType(clang::QualType type) {
            type = type.getNonReferenceType();
            if (type.isVolatileQualified()) { return false; }
            if (type->isArithmeticType() || type->isEnumeralType() || type->isVoidType() || type->isNullPtrType()) { return true; }
            if (type->isPointerType()) { return trustedLibraryType(type->getPointeeType()); }
            if (const auto* array = llvm::dyn_cast<clang::ArrayType>(type.getCanonicalType().getTypePtr())) {
                return trustedLibraryType(array->getElementType());
            }
            const auto* record = type->getAsCXXRecordDecl();
            if (record == nullptr || !isSystemDeclaration(record) || record->getIdentifier() == nullptr) { return false; }
            const auto name = record->getName();
            const auto* scope = record->getDeclContext();
            const bool policy = withinNamespace(scope, "std") && oneOf(name, {
                "allocator", "char_traits", "less", "less_equal", "greater", "greater_equal",
                "equal_to", "not_equal_to", "hash", "identity", "plus", "minus", "multiplies",
            });
            const bool iteratorStorage = withinNamespace(scope, "std") &&
                oneOf(name, {"_Vector_val", "_Simple_types", "_Iter_types", "_String_val", "_String_const_iterator"});
            const bool ordering = (inNamespace(scope, "std") &&
                oneOf(name, {"strong_ordering", "weak_ordering", "partial_ordering", "_Compare_eq", "_Compare_ord",
                    "_CmpUnspecifiedParam"})) ||
                (inNamespace(scope, "std::__cmp_cat") && oneOf(name, {"__unspec", "__literal_zero"}));
            if (!isStandardRecord(record) && !policy && !iteratorStorage && !ordering && !isLibraryIterator(type)) { return false; }
            const auto* spec = llvm::dyn_cast<clang::ClassTemplateSpecializationDecl>(record);
            return spec == nullptr || std::ranges::all_of(spec->getTemplateArgs().asArray(), trustedTemplateArgument);
        }

        [[nodiscard]] const clang::ClassTemplateSpecializationDecl* defaultVector(clang::QualType type) {
            const auto* vector = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
            if (!vector || !isSystemDeclaration(vector) || !isStandardRecord(vector) || vector->getName() != "vector") { return nullptr; }
            const auto* allocator = vector->getTemplateArgs().get(1).getAsType()->getAsCXXRecordDecl();
            return allocator && isSystemDeclaration(allocator) && allocator->isInStdNamespace() &&
                allocator->getName() == "allocator" ? vector : nullptr;
        }

        [[nodiscard]] const clang::ClassTemplateSpecializationDecl* querySequence(clang::QualType type) {
            if (const auto* vector = defaultVector(type)) { return vector; }
            const auto* array = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
            return array && array->getName() == "array" && isSystemDeclaration(array) &&
                isStandardRecord(array) ? array : nullptr;
        }

        [[nodiscard]] bool passiveAggregate(clang::QualType type, unsigned depth = 8) {
            if (trustedLibraryType(type)) { return true; }
            if (depth == 0) { return false; }
            if (const auto* sequence = querySequence(type)) {
                return passiveAggregate(sequence->getTemplateArgs().get(0).getAsType(), depth - 1);
            }
            const auto* record = type->getAsCXXRecordDecl();
            return record && record->isAggregate() && !record->isUnion() && record->getNumBases() == 0 &&
                !record->hasUserDeclaredDestructor() && std::ranges::all_of(record->fields(), [depth](const clang::FieldDecl* field) {
                    const auto type = field->getType();
                    return !field->isMutable() && !field->hasInClassInitializer() && !type->isReferenceType() &&
                        !type.isVolatileQualified() && passiveAggregate(type, depth - 1);
                });
        }

        [[nodiscard]] bool isDirectQuantifier(const clang::CXXOperatorCallExpr& call) {
            if (call.getOperator() != clang::OO_Call || !isRangeOperation(&call) || call.getNumArgs() < 3) { return false; }
            const auto* name = llvm::dyn_cast<clang::DeclRefExpr>(call.getArg(0)->IgnoreParenImpCasts());
            return name && isSystemDeclaration(name->getDecl()) &&
                oneOf(name->getDecl()->getName(), {"any_of", "all_of", "none_of", "count_if"}) &&
                std::all_of(call.arg_begin() + 3, call.arg_end(), [](const clang::Expr* arg) {
                    return llvm::isa<clang::CXXDefaultArgExpr>(arg);
                });
        }

        [[nodiscard]] llvm::StringRef rangeName(const clang::Expr* expr) {
            expr = expr->IgnoreUnlessSpelledInSource()->IgnoreParens();
            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr);
            const auto* var = ref ? llvm::dyn_cast<clang::VarDecl>(ref->getDecl()) : nullptr;
            return var && isSystemDeclaration(var) ? var->getName() : llvm::StringRef{};
        }

        struct QueryViewStep {
            llvm::StringRef name;
            const clang::Expr* source;
            const clang::Expr* argument;
        };

        [[nodiscard]] std::optional<QueryViewStep> queryViewStep(const clang::Expr* expression) {
            const auto* call = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expression->IgnoreUnlessSpelledInSource()->IgnoreParens());
            if (!call || !call->getDirectCallee() || !isSystemDeclaration(call->getDirectCallee()) || !isRangeOperation(call)) {
                return std::nullopt;
            }
            if (call->getOperator() == clang::OO_Pipe && call->getNumArgs() == 2) {
                const auto* closure = call->getArg(1)->IgnoreUnlessSpelledInSource()->IgnoreParens();
                if (rangeName(closure) == "reverse") { return QueryViewStep{"reverse", call->getArg(0), nullptr}; }
                const auto* adaptor = llvm::dyn_cast<clang::CXXOperatorCallExpr>(closure);
                if (!adaptor || adaptor->getOperator() != clang::OO_Call || !adaptor->getDirectCallee() ||
                    !isSystemDeclaration(adaptor->getDirectCallee()) || !isRangeOperation(adaptor) ||
                    adaptor->getNumArgs() != 2) { return std::nullopt; }
                return QueryViewStep{rangeName(adaptor->getArg(0)), call->getArg(0), adaptor->getArg(1)};
            }
            if (call->getOperator() != clang::OO_Call || call->getNumArgs() < 2 || call->getNumArgs() > 3) {
                return std::nullopt;
            }
            // A direct CPO call must come from the views namespace, distinct
            // from similarly named range algorithms.
            const auto* callee = llvm::dyn_cast<clang::DeclRefExpr>(call->getArg(0)->IgnoreParenImpCasts());
            if (!callee || !withinNamespace(callee->getDecl()->getDeclContext(), "std::ranges::views")) {
                return std::nullopt;
            }
            return QueryViewStep{rangeName(call->getArg(0)), call->getArg(1),
                call->getNumArgs() == 3 ? call->getArg(2) : nullptr};
        }

        [[nodiscard]] bool isQuerySlice(const QueryViewStep& step) {
            return oneOf(step.name, {"take", "drop"}) && step.argument &&
                step.argument->getType()->isIntegerType();
        }

        [[nodiscard]] const clang::FunctionDecl* namedFunction(const clang::Expr* expr) {
            expr = expr->IgnoreParenImpCasts();
            if (const auto* address = llvm::dyn_cast<clang::UnaryOperator>(expr)) {
                if (address->getOpcode() != clang::UO_AddrOf) { return nullptr; }
                expr = address->getSubExpr()->IgnoreParenImpCasts();
            }
            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr);
            return ref == nullptr ? nullptr : llvm::dyn_cast<clang::FunctionDecl>(ref->getDecl());
        }

        [[nodiscard]] const clang::FieldDecl* projectedField(const clang::Expr* expr) {
            const auto* address = llvm::dyn_cast<clang::UnaryOperator>(expr->IgnoreParenImpCasts());
            if (!address || address->getOpcode() != clang::UO_AddrOf) { return nullptr; }
            const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(address->getSubExpr()->IgnoreParens());
            const auto* field = ref ? llvm::dyn_cast<clang::FieldDecl>(ref->getDecl()) : nullptr;
            return field && !field->isMutable() && !field->getType()->isReferenceType() && trustedLibraryType(field->getType())
                ? field : nullptr;
        }

        [[nodiscard]] bool checkedViewProducer(const clang::Expr* expr) {
            const auto* record = expr->getType()->getAsCXXRecordDecl();
            if (!record || !isSystemDeclaration(record)) { return false; }
            const auto* call = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expr->IgnoreUnlessSpelledInSource()->IgnoreParens());
            if (!call || !call->getDirectCallee() || !isSystemDeclaration(call->getDirectCallee()) || !isRangeOperation(call)) {
                return false;
            }
            if (call->getOperator() == clang::OO_Pipe) { return true; }
            const auto* adaptor = llvm::dyn_cast<clang::DeclRefExpr>(call->getArg(0)->IgnoreParenImpCasts());
            return adaptor && withinNamespace(adaptor->getDecl()->getDeclContext(), "std::ranges::views");
        }

        [[nodiscard]] bool trustedLibraryArgument(const clang::Expr* expr) {
            const auto* source = expr->IgnoreUnlessSpelledInSource()->IgnoreParens();
            if (llvm::isa<clang::LambdaExpr>(source) || namedFunction(source) != nullptr) { return true; }
            if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(source);
                ref != nullptr && isSystemDeclaration(ref->getDecl()) &&
                withinNamespace(ref->getDecl()->getDeclContext(), "std::ranges::views") &&
                oneOf(ref->getDecl()->getName(), {"reverse", "join", "keys", "values", "elements", "all", "enumerate"})) { return true; }
            if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(source)) {
                const auto* local = llvm::dyn_cast<clang::VarDecl>(ref->getDecl());
                // The initializer is visited as a statement of the current
                // callable. An external or captured view has no such proof.
                if (local && !ref->refersToEnclosingVariableOrCapture() && local->hasLocalStorage() &&
                    local->getType().isConstQualified() && local->hasInit() && checkedViewProducer(local->getInit())) { return true; }
            }
            if (const auto* call = llvm::dyn_cast<clang::CXXOperatorCallExpr>(source);
                call != nullptr && call->getDirectCallee() != nullptr &&
                isSystemDeclaration(call->getDirectCallee()) && isRangeOperation(call)) {
                // The producing expression and its callbacks are visited separately.
                return true;
            }
            return trustedLibraryType(expr->getType());
        }

        [[nodiscard]] bool isReadOnly(const clang::Expr* expr, const clang::ASTContext& ast) {
            if (expr->containsErrors() || expr->getType().isVolatileQualified()) { return false; }
            if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) { return !binary->isAssignmentOp(); }
            if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expr)) { return !unary->isIncrementDecrementOp(); }
            if (const auto* ctor = llvm::dyn_cast<clang::CXXConstructExpr>(expr)) {
                const auto* constructor = ctor->getConstructor();
                return constructor->isTrivial() || trustedLibraryType(ctor->getType());
            }
            if (const auto* temporary = llvm::dyn_cast<clang::CXXBindTemporaryExpr>(expr)) {
                const auto* destructor = temporary->getTemporary()->getDestructor();
                return destructor->isTrivial() || trustedLibraryType(temporary->getType());
            }
            if (llvm::isa<clang::CastExpr, clang::ParenExpr, clang::ConstantExpr, clang::MemberExpr, clang::AbstractConditionalOperator,
                    clang::ArraySubscriptExpr, clang::CXXRewrittenBinaryOperator, clang::ExprWithCleanups,
                    clang::MaterializeTemporaryExpr, clang::InitListExpr, clang::CXXDefaultArgExpr,
                    clang::CXXDefaultInitExpr>(expr)) { return true; }
            return !expr->HasSideEffects(ast);
        }

        [[nodiscard]] const clang::Expr* returnedExpression(const clang::Stmt* statement) {
            if (const auto* body = llvm::dyn_cast_or_null<clang::CompoundStmt>(statement)) {
                statement = body->size() == 1 ? body->body_front() : nullptr;
            }
            const auto* stmt = llvm::dyn_cast_or_null<clang::ReturnStmt>(statement);
            return stmt == nullptr ? nullptr : stmt->getRetValue();
        }

        [[nodiscard]] const clang::FunctionTemplateDecl* plainGenericConstReference(const clang::LambdaExpr& lambda,
            unsigned parameterCount = 1) {
            const auto* op = lambda.getCallOperator();
            const auto* templ = op->getDescribedFunctionTemplate();
            if (op->getNumParams() != parameterCount || templ == nullptr || templ->getTemplateParameters()->size() != parameterCount ||
                op->getTrailingRequiresClause()) { return nullptr; }
            for (unsigned index = 0; index < parameterCount; ++index) {
                const auto* invented = llvm::dyn_cast<clang::TemplateTypeParmDecl>(templ->getTemplateParameters()->getParam(index));
                const auto type = op->getParamDecl(index)->getType();
                if (!invented || !invented->isImplicit() || invented->hasTypeConstraint() || !type->isLValueReferenceType() ||
                    !type->getPointeeType().isConstQualified() || type->getPointeeType().isVolatileQualified() ||
                    !type->getPointeeType()->getAs<clang::TemplateTypeParmType>()) { return nullptr; }
            }
            return templ;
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

        struct PredicateEffects {
            bool mayThrow = false;
            bool observesExternalState = false;
            bool requiresDecodedEntity = false;
            bool borrowsRowStorage = false;

            [[nodiscard]] bool deterministic() const { return !observesExternalState; }
            [[nodiscard]] bool safeToElide() const {
                return deterministic() && !mayThrow && !requiresDecodedEntity && !borrowsRowStorage;
            }

            void include(const PredicateEffects& other) {
                mayThrow |= other.mayThrow;
                observesExternalState |= other.observesExternalState;
                requiresDecodedEntity |= other.requiresDecodedEntity;
                borrowsRowStorage |= other.borrowsRowStorage;
            }
        };

        [[nodiscard]] bool isBorrowedType(clang::QualType type) {
            if (type->isReferenceType() || type->isPointerType()) { return true; }
            const auto* record = type->getAsCXXRecordDecl();
            return isLibraryIterator(type) || (record != nullptr && record->isInStdNamespace() &&
                (withinNamespace(record->getDeclContext(), "std::ranges") ||
                    oneOf(record->getName(), {"basic_string_view", "span", "reference_wrapper", "initializer_list"})));
        }

        class PredicateValidation {
            public:
                explicit PredicateValidation(const clang::ASTContext& ast) : ast_{ast} {}

                [[nodiscard]] bool validate(const clang::LambdaExpr& lambda, clang::QualType entity, bool projection) {
                    if (!validateLambda(lambda, effects_, false, projection)) { return false; }
                    if (entity.isNull() || lambda.isGenericLambda()) { return true; }
                    const auto* parameter = lambda.getCallOperator()->getParamDecl(0);
                    const auto target = parameter->getType().getNonReferenceType();
                    if (ast_.hasSameUnqualifiedType(entity, target)) { return true; }
                    effects_.requiresDecodedEntity = true;
                    const auto* source = entity->getAsCXXRecordDecl();
                    const auto* converted = target->getAsCXXRecordDecl();
                    if (source != nullptr && converted != nullptr && parameter->getType()->isReferenceType() &&
                        source->isDerivedFrom(converted)) { return true; }
                    const auto where = parameter->getBeginLoc();
                    if (source == nullptr || (converted != nullptr && !converted->hasTrivialDestructor() &&
                        !trustedLibraryType(target))) {
                        return fail(where, "implicit entity conversion cannot be verified");
                    }
                    if (converted != nullptr && converted->hasUserDeclaredConstructor()) {
                        return fail(where, "implicit entity constructor conversion cannot be verified");
                    }
                    bool found = false;
                    for (const auto* decl : source->decls()) {
                        const auto* conversion = llvm::dyn_cast<clang::CXXConversionDecl>(decl);
                        if (conversion == nullptr || conversion->isExplicit() ||
                            !ast_.hasSameUnqualifiedType(conversion->getConversionType().getNonReferenceType(), target)) { continue; }
                        if (!validateFunction(conversion, where, effects_)) { return false; }
                        found = true;
                    }
                    return found || fail(where, "implicit entity conversion cannot be verified");
                }

                [[nodiscard]] const PredicateEffects& effects() const { return effects_; }
                [[nodiscard]] clang::SourceLocation failureLocation() const { return failureLocation_; }
                [[nodiscard]] llvm::StringRef failureReason() const { return failureReason_; }

            private:
                bool fail(clang::SourceLocation location, llvm::StringRef reason) {
                    if (failureReason_.empty()) {
                        failureLocation_ = location;
                        failureReason_ = reason;
                    }
                    return false;
                }

                [[nodiscard]] static bool safeValueTransfer(clang::QualType type) {
                    if (type.getNonReferenceType().isVolatileQualified()) { return false; }
                    if (type->isReferenceType() || type->isPointerType() || trustedLibraryType(type)) { return true; }
                    if (const auto* array = llvm::dyn_cast<clang::ArrayType>(type.getCanonicalType().getTypePtr())) {
                        return safeValueTransfer(array->getElementType());
                    }
                    const auto* record = type->getAsCXXRecordDecl();
                    if (record == nullptr || !record->hasDefinition()) { return false; }
                    if (record->isTriviallyCopyable()) { return true; }
                    if (!record->isAggregate() || record->getNumBases() != 0 || record->hasUserDeclaredCopyConstructor() ||
                        record->hasUserDeclaredMoveConstructor() || record->hasUserDeclaredDestructor()) { return false; }
                    return std::all_of(record->field_begin(), record->field_end(), [](const auto* field) {
                        return safeValueTransfer(field->getType());
                    });
                }

                [[nodiscard]] static bool safeParameter(const clang::ParmVarDecl* parameter) {
                    return safeValueTransfer(parameter->getType());
                }

                bool validateLambda(const clang::LambdaExpr& lambda, PredicateEffects& effects, bool callback, bool projection = false) {
                    if (lambda.isMutable()) { return fail(lambda.getBeginLoc(), "mutable lambdas are unsupported"); }
                    for (const auto& capture : lambda.captures()) {
                        effects.observesExternalState |= capture.getCaptureKind() == clang::LCK_ByRef || capture.capturesThis();
                        if (capture.capturesVariable()) {
                            effects.observesExternalState |= isBorrowedType(capture.getCapturedVar()->getType().getNonReferenceType());
                        }
                    }
                    for (const auto* field : lambda.getLambdaClass()->fields()) {
                        if (!safeValueTransfer(field->getType())) {
                            if (callback) {
                                return fail(lambda.getBeginLoc(), "callback capture copy, move, or destruction cannot be verified");
                            }
                            // Lowering wraps and transfers the callable. Preserve the native
                            // construction path when those extra transfers could be observable.
                            effects.requiresDecodedEntity = true;
                        }
                    }
                    if (callback) {
                        for (const auto* init : lambda.capture_inits()) {
                            if (init != nullptr && !validateExpr(init, effects)) { return false; }
                        }
                    }
                    const auto validateBody = [&](const clang::CXXMethodDecl& op) {
                        if (!std::ranges::all_of(op.parameters(), safeParameter)) {
                            return fail(lambda.getBeginLoc(), "parameter copy or destruction cannot be verified");
                        }
                        const auto type = op.getReturnType().getNonReferenceType();
                        effects.borrowsRowStorage |= isBorrowedType(op.getReturnType());
                        if (!callback && !projection && !type->isScalarType()) {
                            return fail(lambda.getBeginLoc(), "use an explicit bool conversion to validate the predicate result");
                        }
                        if (callback && !trustedLibraryType(type)) {
                            return fail(lambda.getBeginLoc(), "callback result may invoke an unverified operation");
                        }
                        if (projection && !trustedLibraryType(type)) { effects.requiresDecodedEntity = true; }
                        return op.getBody() != nullptr && validateStmt(op.getBody(), effects);
                    };

                    if (const auto* fn = lambda.getCallOperator()->getDescribedFunctionTemplate()) {
                        bool checked = false;
                        for (const auto* specialization : fn->specializations()) {
                            if (specialization->getBody() == nullptr) { continue; }
                            if (!validateBody(*llvm::cast<clang::CXXMethodDecl>(specialization))) { return false; }
                            checked = true;
                        }
                        return checked || fail(lambda.getBeginLoc(), "generic lambda has no instantiated body to verify");
                    }
                    return validateBody(*lambda.getCallOperator());
                }

                bool validateFunction(const clang::FunctionDecl* function, clang::SourceLocation location, PredicateEffects& effects) {
                    if (function == nullptr) { return fail(location, "indirect call cannot be verified"); }
                    if (function->isVariadic()) { return fail(location, "variadic call cannot be verified"); }
                    if (!std::ranges::all_of(function->parameters(), safeParameter)) {
                        return fail(location, "parameter copy or destruction cannot be verified");
                    }
                    if (const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(function)) {
                        if (method->isVirtual()) { return fail(location, "virtual dispatch cannot be verified"); }
                        if (!method->isStatic() && !method->isConst()) { return fail(location, "non-const member call cannot be verified"); }
                    }

                    const clang::FunctionDecl* definition = nullptr;
                    const auto* body = function->getBody(definition);
                    if (body == nullptr || isSystemDeclaration(definition)) { return fail(location, "call target has no supported definition"); }
                    if (const auto found = verified_.find(definition); found != verified_.end()) {
                        effects.include(found->second);
                        return true;
                    }
                    if (!active_.insert(definition).second) { return fail(location, "recursive call cannot be verified"); }
                    PredicateEffects summary;
                    const bool accepted = validateStmt(body, summary);
                    active_.erase(definition);
                    if (accepted) {
                        verified_.emplace(definition, summary);
                        effects.include(summary);
                    }
                    return accepted;
                }

                [[nodiscard]] static bool isLocalScalar(const clang::VarDecl& variable) {
                    const auto type = variable.getType();
                    return variable.hasLocalStorage() && !variable.isInitCapture() && variable.hasInit() &&
                        !type.isVolatileQualified() && type->isArithmeticType();
                }

                [[nodiscard]] static bool modifiesLocalScalar(const clang::Expr* expression) {
                    const clang::Expr* destination = nullptr;
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expression); binary && binary->isAssignmentOp()) {
                        destination = binary->getLHS();
                    }
                    if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expression); unary && unary->isIncrementDecrementOp()) {
                        destination = unary->getSubExpr();
                    }
                    const auto* ref = destination ? llvm::dyn_cast<clang::DeclRefExpr>(destination->IgnoreParens()) : nullptr;
                    const auto* variable = ref ? llvm::dyn_cast<clang::VarDecl>(ref->getDecl()) : nullptr;
                    return variable && !ref->refersToEnclosingVariableOrCapture() && isLocalScalar(*variable);
                }

                bool validateStmt(const clang::Stmt* stmt, PredicateEffects& effects) {
                    if (const auto* block = llvm::dyn_cast<clang::CompoundStmt>(stmt)) {
                        return std::all_of(block->body_begin(), block->body_end(), [&](const auto* child) {
                            return validateStmt(child, effects);
                        });
                    }
                    if (const auto* result = llvm::dyn_cast<clang::ReturnStmt>(stmt)) {
                        return result->getRetValue() == nullptr || validateExpr(result->getRetValue(), effects);
                    }
                    if (const auto* declaration = llvm::dyn_cast<clang::DeclStmt>(stmt)) {
                        for (const auto* decl : declaration->decls()) {
                            const auto* variable = llvm::dyn_cast<clang::VarDecl>(decl);
                            if (variable == nullptr || !variable->hasLocalStorage() || !variable->hasInit() ||
                                (!variable->getType().getNonReferenceType().isConstQualified() && !isLocalScalar(*variable))) {
                                return fail(decl->getLocation(), "helper locals must be initialized const variables or local arithmetic values");
                            }
                            if (const auto* record = variable->getType()->getAsCXXRecordDecl()) {
                                if (!record->hasTrivialDestructor() && !trustedLibraryType(variable->getType()) &&
                                    !checkedViewProducer(variable->getInit())) {
                                    return fail(decl->getLocation(), "local destructor cannot be verified");
                                }
                            }
                            if (!validateExpr(variable->getInit(), effects)) { return false; }
                            if (const auto* decomposition = llvm::dyn_cast<clang::DecompositionDecl>(variable)) {
                                for (const auto* binding : decomposition->bindings()) {
                                    const auto* holding = binding->getHoldingVar();
                                    const auto* initializer = holding == nullptr ? binding->getBinding() : holding->getInit();
                                    if (initializer == nullptr || !validateExpr(initializer, effects)) { return false; }
                                }
                            }
                        }
                        return true;
                    }
                    if (const auto* loop = llvm::dyn_cast<clang::CXXForRangeStmt>(stmt)) {
                        const auto* range = loop->getRangeInit();
                        if (!range->getType().isConstQualified() || !querySequence(range->getType()) ||
                            !trustedLibraryType(range->getType()) || !safeValueTransfer(loop->getLoopVariable()->getType())) {
                            return fail(loop->getForLoc(), "range-for requires a verified const standard sequence");
                        }
                        const auto* begin = llvm::cast<clang::VarDecl>(loop->getBeginStmt()->getSingleDecl());
                        const auto* end = llvm::cast<clang::VarDecl>(loop->getEndStmt()->getSingleDecl());
                        const auto* increment = loop->getInc();
                        if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(increment)) {
                            const auto* callee = op->getDirectCallee();
                            if (!callee || !isSystemDeclaration(callee) || !isLibraryIterator(begin->getType())) {
                                return fail(increment->getExprLoc(), "range-for iterator increment cannot be verified");
                            }
                        }
                        else if (!llvm::isa<clang::UnaryOperator>(increment)) {
                            return fail(increment->getExprLoc(), "range-for iterator increment cannot be verified");
                        }
                        if (const auto* init = loop->getInit(); init && !validateStmt(init, effects)) { return false; }
                        return validateExpr(range, effects) && validateExpr(begin->getInit(), effects) &&
                            validateExpr(end->getInit(), effects) && validateExpr(loop->getCond(), effects) &&
                            validateStmt(loop->getLoopVarStmt(), effects) &&
                            validateStmt(loop->getBody(), effects);
                    }
                    if (llvm::isa<clang::NullStmt, clang::BreakStmt, clang::ContinueStmt>(stmt)) { return true; }
                    if (const auto* branch = llvm::dyn_cast<clang::IfStmt>(stmt); branch != nullptr && branch->getCond() != nullptr) {
                        if (const auto* init = branch->getInit(); init && !validateStmt(init, effects)) { return false; }
                        if (const auto* init = branch->getConditionVariableDeclStmt(); init && !validateStmt(init, effects)) { return false; }
                        if (branch->isConstexpr()) {
                            const auto selected = branch->getNondiscardedCase(ast_);
                            if (selected) { return *selected == nullptr || validateStmt(*selected, effects); }
                        }
                        return validateExpr(branch->getCond(), effects) && validateStmt(branch->getThen(), effects) &&
                            (branch->getElse() == nullptr || validateStmt(branch->getElse(), effects));
                    }
                    if (const auto* expression = llvm::dyn_cast<clang::Expr>(stmt)) { return validateExpr(expression, effects); }
                    return fail(stmt->getBeginLoc(), "helper statement cannot be verified");
                }

                bool validateCallback(const clang::Expr* arg, PredicateEffects& effects) {
                    const auto where = arg->getExprLoc();
                    const auto validateTarget = [&](const clang::FunctionDecl* function) {
                        if (!validateFunction(function, where, effects)) { return false; }
                        return trustedLibraryType(function->getReturnType()) ||
                            fail(where, "callback result may invoke an unverified operation");
                    };
                    if (const auto* function = namedFunction(arg)) { return validateTarget(function); }
                    const auto type = arg->getType().getNonReferenceType();
                    const auto* record = type->getAsCXXRecordDecl();
                    if (record == nullptr) { return fail(where, "indirect call cannot be verified"); }
                    if (!safeValueTransfer(type) || record->getNumBases() != 0) {
                        return fail(where, "callback object transfer or dispatch cannot be verified");
                    }
                    bool checked = false;
                    for (const auto* declaration : record->lookup(ast_.DeclarationNames.getCXXOperatorName(clang::OO_Call))) {
                        if (const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(declaration)) {
                            if (!validateTarget(method)) { return false; }
                            checked = true;
                        }
                        else if (const auto* function = llvm::dyn_cast<clang::FunctionTemplateDecl>(declaration)) {
                            if (!llvm::cast<clang::CXXMethodDecl>(function->getTemplatedDecl())->isConst()) {
                                return fail(where, "mutable callback template cannot be verified");
                            }
                            for (const auto* specialization : function->specializations()) {
                                if (specialization->getBody() == nullptr) { continue; }
                                if (!validateTarget(specialization)) { return false; }
                                checked = true;
                            }
                        }
                        else { return fail(where, "callback dispatch cannot be verified"); }
                    }
                    return checked || fail(where, "callback has no instantiated body to verify");
                }

                [[nodiscard]] static bool callbackSlot(const clang::CallExpr& call,
                    llvm::ArrayRef<const clang::Expr*> args, size_t index) {
                    const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(&call);
                    if (const auto* compare = comparisonCallback(libraryOperationName(call), op && isRangeOperation(op), args);
                        compare && compare == args[index]) { return true; }
                    if (op != nullptr) {
                        if (op->getOperator() != clang::OO_Call || !isRangeOperation(op)) { return false; }
                        const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(op->getArg(0)->IgnoreParenImpCasts());
                        if (ref == nullptr) { return false; }
                        const auto name = ref->getDecl()->getName();
                        if (withinNamespace(ref->getDecl()->getDeclContext(), "std::ranges::views")) {
                            return (name == "zip_transform" && index == 0) ||
                                (oneOf(name, {"filter", "transform", "take_while", "drop_while"}) && index + 1 == args.size());
                        }
                        if (args.empty()) { return false; }
                        const auto first = args.front()->getType();
                        const size_t input = (first->isPointerType() || isLibraryIterator(first)) ? 2 : 1;
                        if (oneOf(name, {"any_of", "all_of", "none_of", "find_if", "find_if_not", "count_if",
                            "min", "max", "min_element", "max_element", "is_sorted"})) { return index >= input; }
                        if (oneOf(name, {"count", "find", "contains", "fold_left"})) { return index > input; }
                        return name == "equal" && index >= 2 * input;
                    }
                    const auto name = call.getDirectCallee()->getNameAsString();
                    if (oneOf(name, {"apply", "visit"})) { return index == 0; }
                    if (oneOf(name, {"min", "max", "minmax", "all_of", "any_of", "none_of", "find_if", "count_if"})) { return index >= 2; }
                    return oneOf(name, {"accumulate", "reduce", "clamp"}) && index >= 3;
                }

                [[nodiscard]] bool containsEnum(clang::QualType type, std::unordered_set<const clang::Type*>& visited) const {
                    type = type.getNonReferenceType();
                    if (type->isEnumeralType()) { return true; }
                    if (!visited.insert(type.getCanonicalType().getTypePtr()).second) { return false; }
                    if (type->isPointerType()) { return containsEnum(type->getPointeeType(), visited); }
                    if (const auto* member = type->getAs<clang::MemberPointerType>()) {
                        return containsEnum(member->getPointeeType(), visited);
                    }
                    if (const auto* function = type->getAs<clang::FunctionType>()) {
                        return containsEnum(function->getReturnType(), visited);
                    }
                    if (const auto* array = llvm::dyn_cast<clang::ArrayType>(type.getCanonicalType().getTypePtr())) {
                        return containsEnum(array->getElementType(), visited);
                    }
                    const auto* record = type->getAsCXXRecordDecl();
                    if (!record) { return false; }
                    if (const auto* definition = record->getDefinition(); definition && !isSystemDeclaration(record)) {
                        for (const auto* declaration : definition->lookup(ast_.DeclarationNames.getCXXOperatorName(clang::OO_Call))) {
                            if (const auto* method = llvm::dyn_cast<clang::CXXMethodDecl>(declaration);
                                method && containsEnum(method->getReturnType(), visited)) { return true; }
                            if (const auto* function = llvm::dyn_cast<clang::FunctionTemplateDecl>(declaration);
                                function && std::ranges::any_of(function->specializations(), [&](const auto* specialization) {
                                    return containsEnum(specialization->getReturnType(), visited);
                                })) { return true; }
                        }
                    }
                    const auto* spec = llvm::dyn_cast<clang::ClassTemplateSpecializationDecl>(record);
                    if (spec == nullptr) { return false; }
                    const auto check = [&](const auto& self, const clang::TemplateArgument& argument) -> bool {
                        if (argument.getKind() == clang::TemplateArgument::Type) { return containsEnum(argument.getAsType(), visited); }
                        return argument.getKind() == clang::TemplateArgument::Pack &&
                            std::any_of(argument.pack_begin(), argument.pack_end(), [&](const auto& element) { return self(self, element); });
                    };
                    return std::ranges::any_of(spec->getTemplateArgs().asArray(), [&](const auto& argument) { return check(check, argument); });
                }

                [[nodiscard]] bool containsEnum(clang::QualType type) const {
                    std::unordered_set<const clang::Type*> visited;
                    return containsEnum(type, visited);
                }

                [[nodiscard]] bool hasAssociativeEnumKey(clang::QualType type) const {
                    const auto* record = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(
                        type.getNonReferenceType()->getAsCXXRecordDecl());
                    return record != nullptr && isStandardRecord(record) &&
                        oneOf(record->getName(), {"map", "unordered_map", "set", "unordered_set"}) &&
                        containsEnum(record->getTemplateArgs().get(0).getAsType());
                }

                [[nodiscard]] static std::string libraryOperationName(const clang::CallExpr& call) {
                    auto name = call.getDirectCallee()->getNameAsString();
                    if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(&call);
                        op != nullptr && op->getOperator() == clang::OO_Call) {
                        if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(op->getArg(0)->IgnoreParenImpCasts())) {
                            name = ref->getDecl()->getNameAsString();
                        }
                    }
                    return name;
                }

                [[nodiscard]] static bool usesImplicitComparison(llvm::StringRef name) {
                    return oneOf(name, {"operator==", "operator!=", "operator<", "operator<=", "operator>", "operator>=", "operator<=>",
                        "find", "count", "contains", "contains_subrange", "min", "max", "minmax", "min_element", "max_element",
                        "clamp", "equal", "lexicographical_compare", "is_sorted", "lower_bound", "upper_bound", "equal_range", "split"});
                }

                [[nodiscard]] static size_t rangeInputCount(llvm::ArrayRef<const clang::Expr*> args) {
                    const auto input = args.front()->getType();
                    return input->isPointerType() || isLibraryIterator(input) ? 2 : 1;
                }

                [[nodiscard]] static const clang::Expr* comparisonCallback(llvm::StringRef name, bool rangeOperation,
                    llvm::ArrayRef<const clang::Expr*> args) {
                    if (args.empty()) { return nullptr; }
                    size_t index;
                    if (rangeOperation) {
                        if (oneOf(name, {"min", "max"})) { index = args.size() == 4 ? 2 : 1; }
                        else if (oneOf(name, {"min_element", "max_element", "is_sorted"})) { index = rangeInputCount(args); }
                        else if (oneOf(name, {"equal", "lexicographical_compare", "contains_subrange"})) {
                            index = 2 * rangeInputCount(args);
                        }
                        else { return nullptr; }
                    }
                    else if (oneOf(name, {"min", "max", "minmax"})) {
                        const auto* record = args.front()->getType()->getAsCXXRecordDecl();
                        index = record && record->getIdentifier() && record->getName() == "initializer_list" ? 1 : 2;
                    }
                    else if (name == "clamp") { index = 3; }
                    else { return nullptr; }
                    return index < args.size() ? args[index] : nullptr;
                }

                [[nodiscard]] bool containsEnumSplit(clang::QualType type) const {
                    const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(
                        type.getNonReferenceType()->getAsCXXRecordDecl());
                    if (!spec || !isSystemDeclaration(spec) ||
                        !withinNamespace(spec->getDeclContext(), "std::ranges")) { return false; }
                    if (oneOf(spec->getName(), {"split_view", "lazy_split_view"})) { return containsEnum(type); }
                    const auto nested = [&](const auto& self, const clang::TemplateArgument& arg) -> bool {
                        if (arg.getKind() == clang::TemplateArgument::Type) { return containsEnumSplit(arg.getAsType()); }
                        return arg.getKind() == clang::TemplateArgument::Pack &&
                            std::any_of(arg.pack_begin(), arg.pack_end(), [&](const auto& item) { return self(self, item); });
                    };
                    return std::ranges::any_of(spec->getTemplateArgs().asArray(), [&](const auto& arg) { return nested(nested, arg); });
                }

                [[nodiscard]] static const clang::Expr* booleanCallback(llvm::StringRef name, bool rangeOperation,
                    llvm::ArrayRef<const clang::Expr*> args) {
                    if (args.empty()) { return nullptr; }
                    if (oneOf(name, {"filter", "take_while", "drop_while"})) { return args.back(); }
                    if (!oneOf(name, {"any_of", "all_of", "none_of", "find_if", "find_if_not", "count_if"})) { return nullptr; }
                    const size_t count = rangeOperation ? rangeInputCount(args) : 2;
                    return args.size() > count ? args[count] : nullptr;
                }

                bool validateLibraryOperators(const clang::FunctionDecl* libraryFunction, PredicateEffects& effects) {
                    std::unordered_set<const clang::FunctionDecl*> visited;
                    const auto walk = [&](const auto& self, const clang::Stmt* stmt) -> bool {
                        if (!stmt || llvm::isa<clang::LambdaExpr, clang::CXXNoexceptExpr, clang::UnaryExprOrTypeTraitExpr,
                            clang::RequiresExpr>(stmt)) { return true; }
                        if (const auto* branch = llvm::dyn_cast<clang::IfStmt>(stmt); branch && branch->isConstexpr()) {
                            if (const auto selected = branch->getNondiscardedCase(ast_)) {
                                return self(self, branch->getInit()) && self(self, *selected);
                            }
                        }
                        if (const auto* call = llvm::dyn_cast<clang::CallExpr>(stmt)) {
                            if (const auto* target = call->getDirectCallee()) {
                                if (isSystemDeclaration(target)) {
                                    const clang::FunctionDecl* definition = nullptr;
                                    const auto* body = target->getBody(definition);
                                    if (body && visited.insert(definition).second && !self(self, body)) { return false; }
                                }
                                else if (target->isOverloadedOperator() && target->getOverloadedOperator() != clang::OO_Call &&
                                    !validateFunction(target, call->getExprLoc(), effects)) { return false; }
                            }
                        }
                        return std::ranges::all_of(stmt->children(), [&](const auto* child) { return self(self, child); });
                    };
                    // Standard iterator types can acquire ADL operators through an enum or aggregate element.
                    return walk(walk, libraryFunction->getBody());
                }

                bool validateCall(const clang::CallExpr& call, PredicateEffects& effects) {
                    const auto* callee = call.getDirectCallee();
                    auto args = llvm::ArrayRef(call.getArgs(), call.getNumArgs());
                    const auto* method = llvm::dyn_cast_or_null<clang::CXXMethodDecl>(callee);
                    const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(&call);
                    const bool rangeOperation = op && isRangeOperation(op);
                    const clang::Expr* receiver = nullptr;
                    if (const auto* memberCall = llvm::dyn_cast<clang::CXXMemberCallExpr>(&call)) {
                        receiver = memberCall->getImplicitObjectArgument();
                        if (inheritedStandardObserver(method, receiver)) { receiver = receiver->IgnoreParenImpCasts(); }
                    }
                    else if (op && method && (!method->isStatic() || (rangeOperation && op->getOperator() == clang::OO_Call))) {
                        receiver = args.front();
                        args = args.drop_front();
                    }

                    const bool known = isReadOnlyCall(&call);
                    if (known && isSystemDeclaration(callee)) {
                        const auto name = libraryOperationName(call);
                        if (op && op->getOperator() == clang::OO_Pipe && containsEnumSplit(call.getType())) {
                            return fail(call.getExprLoc(), "implicit standard comparison of enum elements in a split view cannot be verified");
                        }
                        if (receiver != nullptr && !rangeOperation && !trustedLibraryArgument(receiver)) {
                            return fail(call.getExprLoc(), "standard-library receiver has unverified element types or policies");
                        }
                        if (const auto* predicate = booleanCallback(name, rangeOperation, args)) {
                            const auto* record = predicate->getType()->getAsCXXRecordDecl();
                            const bool identity = record && record->getIdentifier() && record->getName() == "identity" &&
                                record->isInStdNamespace() && isSystemDeclaration(record);
                            if (containsEnum(predicate->getType()) || (identity &&
                                std::ranges::any_of(args, [&](const auto* arg) { return containsEnum(arg->getType()); }))) {
                                return fail(call.getExprLoc(), "implicit standard boolean evaluation of enum results cannot be verified");
                            }
                        }
                        if (receiver != nullptr && callee->getNameAsString() == "at" && hasAssociativeEnumKey(receiver->getType())) {
                            return fail(call.getExprLoc(), "implicit standard comparison of enum keys cannot be verified");
                        }
                        const auto slice = op ? queryViewStep(op) : std::nullopt;
                        bool usesPassiveSequence = false;
                        for (size_t index = 0; index < args.size(); ++index) {
                            const auto* arg = args[index];
                            const bool passiveRange = index == 0 && op &&
                                (isDirectQuantifier(*op) || (slice && isQuerySlice(*slice) && arg == slice->source) ||
                                    (args.size() >= 2 && oneOf(name, {"any_of", "all_of", "none_of", "find", "find_if", "find_if_not",
                                        "count", "count_if", "contains", "min_element", "max_element"}) && projectedField(args.back()))) &&
                                querySequence(arg->getType()) && passiveAggregate(arg->getType());
                            const bool trusted = trustedLibraryArgument(arg);
                            usesPassiveSequence |= passiveRange && !trusted;
                            if (!trusted &&
                                !passiveRange &&
                                !(projectedField(arg) && callbackSlot(call, args, index)) &&
                                !(unknownCallable(arg, ast_) && callbackSlot(call, args, index))) {
                                return fail(arg->getExprLoc(), "standard-library argument has unverified element types or policies");
                            }
                        }
                        const bool enumArguments = (receiver != nullptr && containsEnum(receiver->getType())) ||
                            std::ranges::any_of(args, [&](const auto* arg) { return containsEnum(arg->getType()); });
                        if (enumArguments) {
                            if (usesImplicitComparison(name)) {
                                const auto* compare = comparisonCallback(name, rangeOperation, args);
                                if (!compare || (!unknownCallable(compare, ast_) &&
                                    !llvm::isa<clang::LambdaExpr>(compare->IgnoreUnlessSpelledInSource()))) {
                                    return fail(call.getExprLoc(), "implicit standard comparison of enum elements cannot be verified; use a checked callback");
                                }
                                if (containsEnum(compare->getType())) {
                                    return fail(call.getExprLoc(), "implicit standard boolean evaluation of enum comparator results cannot be verified");
                                }
                            }
                            if (oneOf(name, {"accumulate", "reduce", "fold_left"}) &&
                                (args.size() < (name == "fold_left" ? 3 : 4) || (!unknownCallable(args.back(), ast_) &&
                                    !llvm::isa<clang::LambdaExpr>(args.back()->IgnoreUnlessSpelledInSource())))) {
                                return fail(call.getExprLoc(), "implicit standard accumulation of enum elements cannot be verified; use a checked callback");
                            }
                        }
                        if ((enumArguments || usesPassiveSequence) && !validateLibraryOperators(callee, effects)) { return false; }
                        const auto* type = callee->getType()->getAs<clang::FunctionProtoType>();
                        effects.mayThrow |= type == nullptr || !type->isNothrow();
                        // Math calls can depend on the floating-point environment and update errno or FP flags.
                        effects.observesExternalState |= callee->getReturnType().getNonReferenceType()->isRealFloatingType() ||
                            std::ranges::any_of(args, [](const auto* arg) {
                                return arg->getType()->isRealFloatingType();
                            });
                    }
                    else if (isRefObserver(method) || isRefField(callee)) {
                        effects.mayThrow = true;
                        effects.observesExternalState = true;
                        effects.requiresDecodedEntity = true;
                        effects.borrowsRowStorage |= isBorrowedType(callee->getReturnType());
                    }
                    else if (!validateFunction(callee, call.getExprLoc(), effects)) { return false; }

                    for (const auto* arg : args) {
                        if (!unknownCallable(arg, ast_)) { continue; }
                        if (!validateCallback(arg, effects)) { return false; }
                    }
                    return true;
                }

                bool validateExpr(const clang::Expr* expr, PredicateEffects& effects) {
                    const auto where = expr->getExprLoc();
                    if (expr->containsErrors()) { return fail(where, "invalid expression"); }
                    if (expr->getType().isVolatileQualified()) { return fail(where, "volatile access is unsupported"); }
                    if (llvm::isa<clang::CXXNoexceptExpr, clang::UnaryExprOrTypeTraitExpr>(expr)) { return true; }
                    if (llvm::isa<clang::CXXConstCastExpr>(expr)) { return fail(where, "const_cast is unsupported"); }
                    if (const auto* cast = llvm::dyn_cast<clang::CXXDynamicCastExpr>(expr)) {
                        effects.mayThrow |= cast->getTypeAsWritten()->isReferenceType();
                    }
                    if (const auto* cast = llvm::dyn_cast<clang::CastExpr>(expr)) {
                        switch (cast->getCastKind()) {
                            case clang::CK_FloatingCast: case clang::CK_FloatingToIntegral:
                            case clang::CK_IntegralToFloating: case clang::CK_FloatingToBoolean:
                                effects.observesExternalState = true;
                                break;
                            default: break;
                        }
                    }
                    if (llvm::isa<clang::AtomicExpr>(expr)) { return fail(where, "atomic operation is unsupported"); }
                    if (const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(expr)) { return validateLambda(*lambda, effects, true); }
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr)) {
                        if (const auto* variable = llvm::dyn_cast<clang::VarDecl>(ref->getDecl())) {
                            effects.observesExternalState |= variable->hasGlobalStorage() && !variable->isConstexpr();
                        }
                    }
                    if (const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr)) {
                        if (const auto* field = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                            field != nullptr && (field->isMutable() || field->getType()->isReferenceType())) {
                            effects.observesExternalState = true;
                            effects.requiresDecodedEntity = true;
                            effects.borrowsRowStorage |= field->getType()->isReferenceType();
                        }
                        effects.observesExternalState |= member->isArrow();
                    }
                    if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expr)) {
                        if (unary->getOpcode() == clang::UO_AddrOf && namedFunction(unary) == nullptr) {
                            effects.requiresDecodedEntity = true;
                            effects.borrowsRowStorage = true;
                        }
                        effects.observesExternalState |= unary->getOpcode() == clang::UO_Deref;
                    }
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) {
                        effects.observesExternalState |= binary->getLHS()->getType()->isRealFloatingType() ||
                            binary->getRHS()->getType()->isRealFloatingType();
                    }
                    if (const auto* subscript = llvm::dyn_cast<clang::ArraySubscriptExpr>(expr)) {
                        effects.observesExternalState |= subscript->getBase()->getType()->isPointerType();
                    }
                    if (const auto* call = llvm::dyn_cast<clang::CallExpr>(expr)) {
                        if (!validateCall(*call, effects)) { return false; }
                    }
                    else if (llvm::isa<clang::CXXThrowExpr>(expr)) { effects.mayThrow = true; }
                    else if (!isReadOnly(expr, ast_) && !modifiesLocalScalar(expr)) {
                        if (llvm::isa<clang::CXXConstructExpr>(expr)) { return fail(where, "constructor cannot be verified"); }
                        if (llvm::isa<clang::CXXBindTemporaryExpr>(expr)) { return fail(where, "destructor cannot be verified"); }
                        return fail(where, "expression may modify state or cannot be verified");
                    }
                    if (const auto* ctor = llvm::dyn_cast<clang::CXXConstructExpr>(expr)) {
                        if (!ctor->getConstructor()->isDefaultConstructor() && hasAssociativeEnumKey(ctor->getType())) {
                            return fail(where, "implicit standard comparison of enum keys cannot be verified in container construction");
                        }
                        if (!ctor->getConstructor()->isTrivial() &&
                            !std::all_of(ctor->arg_begin(), ctor->arg_end(), trustedLibraryArgument)) {
                            return fail(where, "standard-library constructor has unverified arguments");
                        }
                        effects.mayThrow |= !ctor->getConstructor()->isTrivial();
                    }
                    if (const auto* arg = llvm::dyn_cast<clang::CXXDefaultArgExpr>(expr)) { return validateExpr(arg->getExpr(), effects); }
                    if (const auto* init = llvm::dyn_cast<clang::CXXDefaultInitExpr>(expr)) { return validateExpr(init->getExpr(), effects); }
                    for (const auto* child : expr->children()) {
                        if (child == nullptr) { continue; }
                        const auto* subExpr = llvm::dyn_cast<clang::Expr>(child);
                        if (subExpr == nullptr) { return fail(where, "expression contains an unsupported statement"); }
                        if (!validateExpr(subExpr, effects)) { return false; }
                    }
                    return true;
                }

                const clang::ASTContext& ast_;
                PredicateEffects effects_;
                clang::SourceLocation failureLocation_;
                llvm::StringRef failureReason_;
                std::unordered_set<const clang::FunctionDecl*> active_;
                std::unordered_map<const clang::FunctionDecl*, PredicateEffects> verified_;
        };

        class RawLambda {
            public:
                RawLambda(const clang::ASTContext& ast, const clang::LambdaExpr& lambda, const clang::CXXMethodDecl* specialization,
                    std::string genericEntityType, unsigned parameterIndex = 0)
                    : ast_{ast}, lambda_{lambda}, op_{specialization ? specialization : lambda.getCallOperator()},
                      parameter_{op_->getParamDecl(parameterIndex)}, genericEntityType_{std::move(genericEntityType)},
                      parameterIndex_{parameterIndex} {}

                [[nodiscard]] bool analyze(const PredicateEffects& effects, bool projection, bool joinScope = false,
                    bool select = false) {
                    if (lambda_.isGenericLambda() && (joinScope ? op_ == lambda_.getCallOperator() : genericEntityType_.empty())) {
                        return fallback("generic lambda keeps its original instantiated entity type");
                    }
                    if (effects.requiresDecodedEntity) { return fallback("predicate requires the original entity or callable lifetime"); }
                    const auto* qualifiedType = op_->getType()->getAs<clang::FunctionProtoType>();
                    if (op_->isConsteval() || qualifiedType->hasExceptionSpec() || qualifiedType->hasTrailingReturn() ||
                        (!projection && !op_->getReturnType()->isArithmeticType() && !op_->getReturnType()->isEnumeralType())) {
                        return fallback("predicate signature must be preserved");
                    }
                    if (parameter_->getIdentifier() == nullptr || !parameter_->getType()->isLValueReferenceType()) {
                        return fallback("raw evaluation requires a named const entity reference");
                    }

                    const auto type = parameter_->getType()->getPointeeType();
                    entity_ = type->getAsCXXRecordDecl();
                    if (!type.isConstQualified() || type.isVolatileQualified() || entity_ == nullptr ||
                        !entity_->isAggregate() || entity_->isUnion() || entity_->getNumBases() != 0 ||
                        entity_->getIdentifier() == nullptr) { return fallback("entity does not expose a supported aggregate layout"); }

                    for (const auto& capture : lambda_.captures()) {
                        if (!capture.capturesVariable()) { return fallback("predicate captures this"); }
                        if (capture.getCaptureKind() == clang::LCK_ByRef) { hasReferenceCapture_ = true; }
                    }

                    const auto range = fileRange(lambda_.getSourceRange());
                    const auto parameterRange = fileRange(parameter_->getSourceRange());
                    const auto* body = op_->getBody();
                    if (range.isInvalid() || parameterRange.isInvalid() || body->getBeginLoc().isMacroID()) {
                        return fallback("predicate source cannot be rewritten");
                    }
                    range_ = range;
                    if ((!lambda_.isGenericLambda() && !addEdit(parameterRange, "const auto& " + parameter_->getNameAsString())) ||
                        !collectBody(body) || (!joinScope && fields_.empty())) {
                        return fallback("predicate has no rewritable field access");
                    }
                    RemainingRowUses rowUses{*parameter_, rewrittenUses_};
                    RemainingRowUses spelledUses{*lambda_.getCallOperator()->getParamDecl(parameterIndex_), rewrittenUses_};
                    if (!rowUses.TraverseStmt(op_->getBody()) || (lambda_.isGenericLambda() && !spelledUses.TraverseStmt(lambda_.getBody()))) {
                        return fallback("predicate uses the entity or a field in a type-sensitive context");
                    }

                    if (joinScope) { return true; }

                    const auto entityType = lambda_.isGenericLambda() ? genericEntityType_ : spelledEntityType();
                    if (entityType.empty()) { return fallback("entity type cannot be recovered from source"); }
                    if (!projection && !lambda_.isGenericLambda() && !hasReferenceCapture_) {
                        // Leading bounds can still be used when the residual may have effects.
                        // Skipping this entire predicate via another pipeline stage's bounds
                        // requires both its structure and effects to permit elision.
                        guardsOnly_ = collectBodyIndexGuards(body) && effects.safeToElide();
                    }
                    prefix_ = "::akkaradb::query::detail::";
                    prefix_ += projection ? "makeAotSelector<" :
                        (indexBounds_.empty() ? "makeAotPredicate<" : "makeIndexedAotPredicate<");
                    prefix_ += entityType;
                    if (select) { prefix_ += selectorFields(body, entityType); }
                    prefix_ += projection ? ">(" : ", true>(";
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
                            indexCode_ += bound.collection ? "::akkaradb::query::detail::makeCollectionIndexBound<&" :
                                "::akkaradb::query::detail::makeIndexBound<&";
                            const auto member = entityType + "::" + bound.field;
                            indexCode_ += member + ", ::akkaradb::query::detail::IndexOp::" + bound.op;
                            if (bound.collection && (!bound.elementMember.empty() || bound.quantifier != 0)) {
                                indexCode_ += bound.elementMember.empty() ? ", nullptr" :
                                    ", &::akkaradb::query::detail::CollectionElement<&" + member + ">::" + bound.elementMember;
                                if (bound.quantifier != 0) { indexCode_ += ", " + std::to_string(bound.quantifier); }
                            }
                            indexCode_ += ">(" + bound.value + "),";
                        }
                        if (activeUnion != 0) { indexCode_.back() = ')'; indexCode_ += ','; }
                        indexCode_ += "}; } else { ";
                    }
                    return true;
                }

                [[nodiscard]] llvm::StringRef fallbackReason() const { return fallbackReason_; }
                [[nodiscard]] bool hasFields() const { return !fields_.empty(); }
                [[nodiscard]] bool hasIndexBounds() const { return !indexBounds_.empty(); }
                [[nodiscard]] bool hasReferenceCapture() const { return hasReferenceCapture_; }
                [[nodiscard]] bool safeToElide() const { return guardsOnly_; }

                [[nodiscard]] bool disjointJoinEdits(const RawLambda& right) const {
                    const auto& sources = ast_.getSourceManager();
                    for (const auto& lhs : edits_) {
                        for (const auto& rhs : right.edits_) {
                            if (sources.isBeforeInTranslationUnit(lhs.range.getBegin(), rhs.range.getEnd()) &&
                                sources.isBeforeInTranslationUnit(rhs.range.getBegin(), lhs.range.getEnd())) { return false; }
                        }
                    }
                    return true;
                }

                bool applyJoin(clang::Rewriter& rewriter, const RawLambda& right, std::string_view keys) const {
                    for (const auto* scope : {this, &right}) {
                        for (const auto& edit : scope->edits_) {
                            if (rewriter.ReplaceText(edit.range, edit.text)) { return false; }
                        }
                    }
                    const auto prefix = "::akkaradb::query::detail::makeAotJoinPredicate<" + std::string{keys} + ">(";
                    return !rewriter.InsertTextAfterToken(lambda_.getBody()->getBeginLoc(),
                            fieldDeclarations() + right.fieldDeclarations()) &&
                        !rewriter.InsertTextBefore(range_.getBegin(), prefix) &&
                        !rewriter.InsertTextBefore(range_.getEnd(), ")");
                }

                bool apply(clang::Rewriter& rewriter) const {
                    // Keep capture initializers intact. They may contain their own queries.
                    for (const auto& edit : edits_) {
                        if (rewriter.ReplaceText(edit.range, edit.text)) { return false; }
                    }
                    const auto declarations = indexCode_ + fieldDeclarations();
                    if (!indexCode_.empty() && rewriter.InsertTextBefore(lambda_.getBody()->getEndLoc(), " } ")) { return false; }
                    const char* suffix = indexCode_.empty() ? ")" : guardsOnly_ ? ", ::std::true_type{})" : ", ::std::false_type{})";
                    return !rewriter.InsertTextAfterToken(lambda_.getBody()->getBeginLoc(), declarations) &&
                        !rewriter.InsertTextBefore(range_.getBegin(), prefix_) &&
                        !rewriter.InsertTextBefore(range_.getEnd(), suffix);
                }

            private:
                [[nodiscard]] std::string selectorFields(const clang::Stmt* body, const std::string& entity) const {
                    const auto* result = returnedExpression(body);
                    if (!result) { return {}; }
                    const auto fieldFor = [&](const clang::Expr* expr, clang::QualType type) {
                        const auto* field = directField(expr->IgnoreUnlessSpelledInSource());
                        return field && !type->isReferenceType() &&
                            (type->isIntegerType() || narrowString(type)) &&
                            ast_.hasSameUnqualifiedType(field->getType(), type) ? field : nullptr;
                    };
                    const auto output = op_->getReturnType();
                    if (const auto* field = fieldFor(result, output)) { return ", &" + entity + "::" + field->getNameAsString(); }
                    const auto* product = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(output->getAsCXXRecordDecl());
                    const auto* construction = llvm::dyn_cast<clang::CXXConstructExpr>(result->IgnoreUnlessSpelledInSource());
                    if (!product || !product->isInStdNamespace() || !isSystemDeclaration(product) || !construction ||
                        !oneOf(product->getName(), {"pair", "tuple"})) { return {}; }
                    auto types = product->getTemplateArgs().asArray();
                    if (types.size() == 1 && types.front().getKind() == clang::TemplateArgument::Pack) {
                        types = types.front().getPackAsArray();
                    }
                    if (types.empty() || types.size() != construction->getNumArgs()) { return {}; }
                    std::string metadata = ", ::akkaradb::query::detail::QueryFields<";
                    for (unsigned i = 0; i < types.size(); ++i) {
                        if (types[i].getKind() != clang::TemplateArgument::Type) { return {}; }
                        const auto* field = fieldFor(construction->getArg(i), types[i].getAsType());
                        if (!field) { return {}; }
                        if (i) { metadata += ", "; }
                        metadata += "&" + entity + "::" + field->getNameAsString();
                    }
                    return metadata + ">{}";
                }

                [[nodiscard]] std::string fieldDeclarations() const {
                    std::string declarations;
                    for (const auto& fields : fields_) {
                        std::string indices;
                        std::string access = "entity";
                        for (const auto* field : fields) {
                            if (!indices.empty()) { indices += ", "; }
                            indices += std::to_string(field->getFieldIndex());
                            access += "." + field->getNameAsString();
                        }
                        declarations += " auto " + slotName(fields) + " = ::akkaradb::query::detail::makeAotField<" +
                            indices + ">(" + parameter_->getNameAsString() +
                            ", [](const auto& entity) -> decltype(auto) { return (" + access + "); }); ";
                    }
                    return declarations;
                }

                [[nodiscard]] std::string spelledEntityType() const {
                    // Recover the type as spelled so local types and aliases stay in scope.
                    const auto* typeInfo = parameter_->getTypeSourceInfo();
                    const auto refLoc = typeInfo->getTypeLoc().getAs<clang::LValueReferenceTypeLoc>();
                    if (!refLoc) { return {}; }
                    const auto typeRange = fileRange(refLoc.getPointeeLoc().getSourceRange());
                    if (typeRange.isInvalid()) { return {}; }
                    const auto type = clang::Lexer::getSourceText(typeRange, ast_.getSourceManager(), ast_.getLangOpts());
                    return type.empty() ? std::string{} : "::std::remove_cv_t<" + type.str() + ">";
                }

                bool fallback(llvm::StringRef reason) {
                    if (fallbackReason_.empty()) { fallbackReason_ = reason; }
                    return false;
                }

                bool collectBody(const clang::Stmt* statement) {
                    if (const auto* expr = llvm::dyn_cast<clang::Expr>(statement)) { return collect(expr); }
                    if (const auto* decl = llvm::dyn_cast<clang::DeclStmt>(statement)) {
                        for (const auto* node : decl->decls()) {
                            const auto* variable = llvm::dyn_cast<clang::VarDecl>(node);
                            if (variable == nullptr || variable->getInit() == nullptr || !collect(variable->getInit())) { return false; }
                        }
                        return true;
                    }
                    for (const auto* child : statement->children()) {
                        if (child != nullptr && !collectBody(child)) { return false; }
                    }
                    return true;
                }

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
                    bool collection = false;
                    std::string elementMember{};
                    size_t quantifier = 0;
                };

                [[nodiscard]] const clang::FieldDecl* directField(const clang::Expr* expr) const {
                    const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr->IgnoreParenImpCasts());
                    if (member == nullptr || member->isArrow()) { return nullptr; }
                    const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(member->getBase()->IgnoreParenImpCasts());
                    if (base == nullptr || base->getDecl() != parameter_) { return nullptr; }
                    return llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                }

                [[nodiscard]] static bool narrowString(clang::QualType type) {
                    return isDefaultNarrowString(type);
                }

                [[nodiscard]] bool ownedCapture(const clang::Expr* expr) const {
                    const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr);
                    return ref != nullptr && std::any_of(lambda_.capture_begin(), lambda_.capture_end(), [&](const auto& capture) {
                        return capture.getCaptureKind() == clang::LCK_ByCopy && capture.capturesVariable() &&
                            capture.getCapturedVar() == ref->getDecl();
                    });
                }

                [[nodiscard]] bool stableIntegerExpression(const clang::Expr* expr) const {
                    expr = expr->IgnoreParens();
                    if (!expr->getType()->isIntegerType() || expr->getType().isVolatileQualified()) { return false; }
                    if (llvm::isa<clang::IntegerLiteral, clang::CharacterLiteral, clang::CXXBoolLiteralExpr>(expr)) { return true; }
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr)) {
                        const auto* variable = llvm::dyn_cast<clang::VarDecl>(ref->getDecl());
                        return variable != nullptr && variable->getDeclContext() != op_ &&
                            variable->isUsableInConstantExpressions(ast_);
                    }
                    if (!llvm::isa<clang::CastExpr, clang::UnaryOperator, clang::BinaryOperator,
                        clang::ConditionalOperator, clang::InitListExpr>(expr)) { return false; }
                    const auto children = expr->children();
                    return std::all_of(children.begin(), children.end(), [&](const clang::Stmt* child) {
                        const auto* sub = llvm::dyn_cast_or_null<clang::Expr>(child);
                        return sub != nullptr && stableIntegerExpression(sub);
                    });
                }

                bool addIndexBound(const clang::FieldDecl& field, llvm::StringRef op, const clang::Expr* limit,
                    clang::QualType element = {}, const clang::FieldDecl* elementMember = nullptr) {
                    if (field.isMutable() || field.isBitField() || field.getType().isVolatileQualified()) { return false; }
                    limit = limit->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    const auto fieldType = element.isNull() ? field.getType() : element;
                    if (fieldType->isIntegerType()) {
                        if (!limit->getType()->isIntegerType() ||
                            (!ownedCapture(limit) &&
                                (!stableIntegerExpression(limit) || !limit->getIntegerConstantExpr(ast_)))) { return false; }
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
                    indexBounds_.push_back({field.getNameAsString(), op.str(), text.str(), 0, !element.isNull(),
                        elementMember ? elementMember->getNameAsString() : std::string{}});
                    return true;
                }

                [[nodiscard]] static llvm::StringRef comparisonBound(clang::BinaryOperatorKind opcode) {
                    switch (opcode) {
                        case clang::BO_EQ: return "equal";
                        case clang::BO_LT: return "less";
                        case clang::BO_LE: return "lessEqual";
                        case clang::BO_GT: return "greater";
                        case clang::BO_GE: return "greaterEqual";
                        default: return {};
                    }
                }

                [[nodiscard]] bool preservesIntegralOrder(clang::QualType stored, clang::QualType compared) const {
                    return compared->isIntegerType() &&
                        (!stored->isSignedIntegerType() || compared->isSignedIntegerType()) &&
                        ast_.getIntWidth(stored) <= ast_.getIntWidth(compared);
                }

                bool integralGuard(clang::BinaryOperatorKind opcode, const clang::Expr* member, const clang::Expr* value) {
                    const auto* field = directField(member);
                    const auto bound = comparisonBound(opcode);
                    return field && field->getType()->isIntegerType() && !bound.empty() &&
                        preservesIntegralOrder(field->getType(), member->getType()) && addIndexBound(*field, bound, value);
                }

                bool collectIntegralGuard(const clang::BinaryOperator& comparison, clang::BinaryOperatorKind opcode) {
                    return integralGuard(opcode, comparison.getLHS(), comparison.getRHS()) ||
                        integralGuard(clang::BinaryOperator::reverseComparisonOp(opcode), comparison.getRHS(), comparison.getLHS());
                }

                bool collectBodyIndexGuards(const clang::Stmt* body) {
                    const auto* block = llvm::dyn_cast<clang::CompoundStmt>(body);
                    if (block == nullptr) { return false; }
                    for (const auto* item : block->body()) {
                        if (const auto* result = llvm::dyn_cast<clang::ReturnStmt>(item)) {
                            return result->getRetValue() && collectIndexGuards(result->getRetValue());
                        }
                        if (const auto* declaration = llvm::dyn_cast<clang::DeclStmt>(item);
                            declaration && declaration->isSingleDecl()) {
                            const auto* local = llvm::dyn_cast<clang::VarDecl>(declaration->getSingleDecl());
                            if (local && local->isConstexpr() && local->hasLocalStorage() &&
                                local->getType()->isIntegerType() && local->getInit() &&
                                local->getInit()->getIntegerConstantExpr(ast_)) { continue; }
                        }
                        const auto* branch = llvm::dyn_cast<clang::IfStmt>(item);
                        if (!branch || branch->isConstexpr() || branch->getInit() || branch->getConditionVariable() ||
                            branch->getElse() || !branch->getCond()) { return false; }
                        const auto* reject = returnedExpression(branch->getThen());
                        const auto* literal = reject ? llvm::dyn_cast<clang::CXXBoolLiteralExpr>(reject->IgnoreParenImpCasts()) : nullptr;
                        const auto* comparison = llvm::dyn_cast<clang::BinaryOperator>(branch->getCond()->IgnoreParenImpCasts());
                        if (!literal || literal->getValue() || !comparison ||
                            (!comparison->isRelationalOp() && !comparison->isEqualityOp()) ||
                            !collectIntegralGuard(*comparison, clang::BinaryOperator::negateComparisonOp(comparison->getOpcode()))) {
                            return false;
                        }
                    }
                    return false;
                }

                bool collectUnionTerms(const clang::Expr* expr) {
                    expr = expr->IgnoreParenImpCasts();
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr);
                        binary != nullptr && binary->getOpcode() == clang::BO_LOr) {
                        return collectUnionTerms(binary->getLHS()) && collectUnionTerms(binary->getRHS());
                    }
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) {
                        return (binary->isRelationalOp() || binary->getOpcode() == clang::BO_EQ) &&
                            collectIntegralGuard(*binary, binary->getOpcode());
                    }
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
                        return (binary->isRelationalOp() || binary->isEqualityOp()) && collectIntegralGuard(*binary, binary->getOpcode());
                    }
                    if (const auto* rewritten = llvm::dyn_cast<clang::CXXRewrittenBinaryOperator>(expr)) {
                        if (rewritten->getOperator() == clang::BO_EQ) {
                            return collectIndexGuards(rewritten->getSemanticForm());
                        }
                        if (rewritten->getOperator() == clang::BO_NE) {
                            const auto* negated = llvm::dyn_cast<clang::UnaryOperator>(rewritten->getSemanticForm()->IgnoreParenImpCasts());
                            const auto* equality = negated && negated->getOpcode() == clang::UO_LNot ?
                                llvm::dyn_cast<clang::CXXOperatorCallExpr>(negated->getSubExpr()->IgnoreParenImpCasts()) : nullptr;
                            if (equality && equality->getOperator() == clang::OO_EqualEqual) {
                                if (const auto lookup = comparedRangeFind(*equality)) { collectCollectionGuard(*lookup->first, true); }
                            }
                            return false;
                        }
                    }
                    if (const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expr)) {
                        // A collection bound can narrow candidates, but it does not make
                        // later guards eligible to skip the original quantifier.
                        if (collectCollectionGuard(*op)) { return false; }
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

                using Fields = std::vector<const clang::FieldDecl*>;

                struct FieldPath {
                    Fields fields;
                    const clang::DeclRefExpr* root;
                };

                [[nodiscard]] std::string slotName(const Fields& fields) const {
                    std::string name = parameterIndex_ == 0 ? "__akkara_aot_field" : "__akkara_aot_right_field";
                    for (const auto* field : fields) { name += "_" + std::to_string(field->getFieldIndex()); }
                    return name;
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

                [[nodiscard]] std::optional<FieldPath> memberPath(const clang::Expr* expr, bool allowElementRange = false) const {
                    Fields path;
                    for (const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr->IgnoreParenImpCasts()); member != nullptr;
                        member = llvm::dyn_cast<clang::MemberExpr>(expr)) {
                        const auto* field = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                        if (member->isArrow() || field == nullptr || field->getIdentifier() == nullptr ||
                            field->isBitField() || field->isMutable() ||
                            field->getType()->isReferenceType() || field->getType().isVolatileQualified()) { return std::nullopt; }
                        expr = member->getBase()->IgnoreParenImpCasts();
                        const auto* parent = expr->getType()->getAsCXXRecordDecl();
                        if (parent == nullptr || !parent->isAggregate() || parent->isUnion() || parent->getNumBases() != 0 ||
                            parent->getCanonicalDecl() != field->getParent()->getCanonicalDecl()) { return std::nullopt; }
                        path.push_back(field);
                    }
                    const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(expr);
                    if (path.empty() || base == nullptr || base->getDecl() != parameter_ ||
                        (!allowElementRange && !canReadField(path.front()->getType()))) {
                        return std::nullopt;
                    }
                    std::ranges::reverse(path);
                    return FieldPath{std::move(path), base};
                }

                [[nodiscard]] std::string fieldAccess(const FieldPath& field, std::string_view suffix) {
                    if (std::ranges::find(fields_, field.fields) == fields_.end()) { fields_.push_back(field.fields); }
                    rewrittenUses_.insert(field.root->getLocation().getRawEncoding());
                    return slotName(field.fields) + std::string{suffix};
                }

                bool rewriteField(const clang::Expr& source, const FieldPath& field, std::string_view suffix) {
                    return addEdit(fileRange(source.getSourceRange()), fieldAccess(field, suffix));
                }

                [[nodiscard]] static bool plainStringArgument(const clang::Expr* argument) {
                    if (llvm::isa<clang::CXXDefaultArgExpr>(argument)) { return true; }
                    const auto input = argument->IgnoreUnlessSpelledInSource()->getType();
                    if (input->isIntegerType()) { return true; }
                    if (input->isPointerType()) { return input->getPointeeType()->isCharType(); }
                    if (const auto* array = llvm::dyn_cast<clang::ConstantArrayType>(input.getCanonicalType().getTypePtr())) {
                        return array->getElementType()->isCharType();
                    }
                    return isDefaultNarrowString(input, true);
                }

                [[nodiscard]] static bool equivalentStringObserver(const clang::CXXMemberCallExpr& call, bool signOnly) {
                    const auto* method = call.getMethodDecl();
                    if (method == nullptr || !isSystemDeclaration(method) || !narrowString(call.getImplicitObjectArgument()->getType())) {
                        return false;
                    }
                    const auto name = method->getNameAsString();
                    // Positional compare overloads can throw a string-specific out_of_range.
                    return ((name == "compare" && signOnly && call.getNumArgs() == 1) ||
                        oneOf(name, {"size", "length", "empty", "starts_with", "ends_with", "contains",
                            "find", "rfind", "find_first_of", "find_first_not_of", "find_last_of", "find_last_not_of"})) &&
                        std::all_of(call.arg_begin(), call.arg_end(), plainStringArgument);
                }

                [[nodiscard]] std::optional<bool> rewriteBorrowedStringComparison(const clang::Expr& expr) {
                    const auto systemOperator = [](const clang::CXXOperatorCallExpr* call) {
                        const auto* callee = call ? call->getDirectCallee() : nullptr;
                        return callee && callee->isInStdNamespace() && isSystemDeclaration(callee) && callee->getNumParams() == 2;
                    };
                    const auto* operation = llvm::dyn_cast<clang::CXXOperatorCallExpr>(&expr);
                    clang::BinaryOperatorKind opcode;
                    const clang::Expr* operands[2];
                    if (const auto* rewritten = llvm::dyn_cast<clang::CXXRewrittenBinaryOperator>(&expr)) {
                        const auto form = rewritten->getDecomposedForm();
                        if (clang::BinaryOperator::isRelationalOp(form.Opcode) &&
                            !systemOperator(llvm::dyn_cast<clang::CXXOperatorCallExpr>(
                                rewritten->getSemanticForm()->IgnoreParenImpCasts()))) { return std::nullopt; }
                        operation = llvm::dyn_cast<clang::CXXOperatorCallExpr>(form.InnerBinOp->IgnoreParenImpCasts());
                        opcode = form.Opcode;
                        operands[0] = form.LHS;
                        operands[1] = form.RHS;
                    }
                    else {
                        if (!operation || operation->getNumArgs() != 2 || !operation->isComparisonOp()) { return std::nullopt; }
                        opcode = clang::BinaryOperator::getOverloadedOpcode(operation->getOperator());
                        operands[0] = operation->getArg(0);
                        operands[1] = operation->getArg(1);
                    }
                    constexpr auto allowed = [](clang::BinaryOperatorKind op) {
                        return op == clang::BO_EQ || op == clang::BO_NE || op == clang::BO_Cmp ||
                            clang::BinaryOperator::isRelationalOp(op);
                    };
                    if (!allowed(opcode) || !systemOperator(operation) || operation->getOperatorLoc().isMacroID()) { return std::nullopt; }

                    std::optional<FieldPath> paths[2];
                    std::string inputs[2];
                    for (unsigned i = 0; i < 2; ++i) {
                        const auto* operand = operands[i]->IgnoreParenImpCasts();
                        if (isDefaultNarrowString(operand->getType())) { paths[i] = memberPath(operand); }
                        if (paths[i]) { continue; }
                        const auto* literal = llvm::dyn_cast<clang::StringLiteral>(operand);
                        const auto* name = llvm::dyn_cast<clang::DeclRefExpr>(operand);
                        if ((!literal || !literal->isOrdinary()) &&
                            (!name || !llvm::isa<clang::VarDecl>(name->getDecl()) ||
                                !isDefaultNarrowString(operand->getType()) || operand->getType().isVolatileQualified())) {
                            return std::nullopt;
                        }
                        const auto range = fileRange(operands[i]->getSourceRange());
                        if (range.isInvalid()) { return std::nullopt; }
                        inputs[i] = "::std::string_view{" +
                            clang::Lexer::getSourceText(range, ast_.getSourceManager(), ast_.getLangOpts()).str() + "}";
                    }
                    if (!paths[0] && !paths[1]) { return std::nullopt; }
                    const auto range = fileRange(expr.getSourceRange());
                    if (range.isInvalid()) { return std::nullopt; }
                    for (unsigned i = 0; i < 2; ++i) {
                        if (paths[i]) { inputs[i] = fieldAccess(*paths[i], ".stringView()"); }
                    }
                    // Qualify the comparison and its ordering check to keep user overloads out.
                    const bool equality = opcode == clang::BO_EQ || opcode == clang::BO_NE;
                    std::string result = equality ? "::std::operator==(" : "::std::operator<=>(";
                    result += inputs[0] + ", " + inputs[1] + ")";
                    switch (opcode) {
                        case clang::BO_NE: result = "!" + result; break;
                        case clang::BO_LT: result = "::std::is_lt(" + result + ")"; break;
                        case clang::BO_LE: result = "::std::is_lteq(" + result + ")"; break;
                        case clang::BO_GT: result = "::std::is_gt(" + result + ")"; break;
                        case clang::BO_GE: result = "::std::is_gteq(" + result + ")"; break;
                        default: break;
                    }
                    return addEdit(range, "(" + result + ")");
                }

                [[nodiscard]] static clang::QualType collectionElement(clang::QualType type) {
                    const auto* spec = llvm::dyn_cast_or_null<clang::ClassTemplateSpecializationDecl>(type->getAsCXXRecordDecl());
                    if (spec == nullptr || !isSystemDeclaration(spec) || !isStandardRecord(spec) ||
                        !oneOf(spec->getName(), {"vector", "array"})) { return {}; }
                    const auto element = spec->getTemplateArgs().get(0).getAsType();
                    return element->isArithmeticType() || element->isEnumeralType() ? element : clang::QualType{};
                }

                [[nodiscard]] static size_t suppliedArgs(const clang::CallExpr& call) {
                    return static_cast<size_t>(std::count_if(call.arg_begin(), call.arg_end(),
                        [](const auto* arg) { return !llvm::isa<clang::CXXDefaultArgExpr>(arg); }));
                }

                bool collectionComparison(const clang::FieldDecl& field, clang::QualType element,
                    const clang::ParmVarDecl& parameter, const clang::Expr* expression) {
                    expression = expression->IgnoreParenImpCasts();
                    const auto isParameter = [&](const clang::Expr* operand) {
                        const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(operand->IgnoreParenImpCasts());
                        return ref && ref->getDecl() == &parameter;
                    };
                    const auto target = [&](const clang::Expr* operand) -> std::optional<const clang::FieldDecl*> {
                        if (isParameter(operand)) { return {static_cast<const clang::FieldDecl*>(nullptr)}; }
                        const auto* member = llvm::dyn_cast<clang::MemberExpr>(operand->IgnoreParenImpCasts());
                        if (!member || member->isArrow() || !isParameter(member->getBase())) { return std::nullopt; }
                        const auto* leaf = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                        const auto* record = element->getAsCXXRecordDecl();
                        if (!leaf || !record || leaf->getParent() != record || !leaf->getIdentifier() || leaf->isMutable() ||
                            leaf->isBitField() || leaf->getType()->isReferenceType() || leaf->getType().isVolatileQualified()) {
                            return std::nullopt;
                        }
                        return leaf;
                    };
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expression)) {
                        // A leading comparison supplies a necessary condition on
                        // the same element; the full expression remains residual.
                        if (binary->getOpcode() == clang::BO_LAnd) {
                            return collectionComparison(field, element, parameter, binary->getLHS()) &&
                                collectionComparison(field, element, parameter, binary->getRHS());
                        }
                        const auto left = target(binary->getLHS());
                        const auto right = target(binary->getRHS());
                        if (left.has_value() == right.has_value()) { return false; }
                        const auto* leaf = left ? *left : *right;
                        const auto key = leaf ? leaf->getType() : element;
                        const auto* compared = left ? binary->getLHS() : binary->getRHS();
                        if (!key->isIntegerType() || !preservesIntegralOrder(key, compared->getType())) { return false; }
                        const auto opcode = binary->getOpcode();
                        const auto op = comparisonBound(left || !binary->isComparisonOp() ? opcode :
                            clang::BinaryOperator::reverseComparisonOp(opcode));
                        return !op.empty() && addIndexBound(field, op, left ? binary->getRHS() : binary->getLHS(), key, leaf);
                    }
                    if (const auto* rewritten = llvm::dyn_cast<clang::CXXRewrittenBinaryOperator>(expression)) {
                        if (rewritten->getOperator() != clang::BO_EQ) { return false; }
                        expression = rewritten->getSemanticForm()->IgnoreParenImpCasts();
                    }
                    const auto* op = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expression);
                    if (!op || op->getOperator() != clang::OO_EqualEqual || op->getNumArgs() != 2 ||
                        !op->getDirectCallee() || !isSystemDeclaration(op->getDirectCallee()) ||
                        !op->getDirectCallee()->isInStdNamespace()) { return false; }
                    for (unsigned side = 0; side != 2; ++side) {
                        if (const auto leaf = target(op->getArg(side))) {
                            const auto key = *leaf ? (*leaf)->getType() : element;
                            return narrowString(key) && addIndexBound(field, "equal", op->getArg(1 - side), key, *leaf);
                        }
                    }
                    return false;
                }

                bool collectCollectionGuard(const clang::CXXOperatorCallExpr& expression, bool positiveFind = false) {
                    const auto* call = &expression;
                    if (call->getOperator() == clang::OO_ExclaimEqual) {
                        const auto lookup = comparedRangeFind(*call);
                        if (!lookup || rangeName(lookup->first->getArg(0)) != "find") { return false; }
                        call = lookup->first;
                        positiveFind = true;
                    }
                    if (call->getOperator() != clang::OO_Call || !call->getDirectCallee() ||
                        !isSystemDeclaration(call->getDirectCallee()) || !isRangeOperation(call) || suppliedArgs(*call) != 3) {
                        return false;
                    }
                    const auto name = rangeName(call->getArg(0));
                    if (positiveFind ? name != "find" : !oneOf(name, {"any_of", "contains"})) { return false; }
                    const auto* source = call->getArg(1)->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    const auto* field = directField(source);
                    const auto* vector = defaultVector(source->getType());
                    if (!field || !vector || field->getParent() != parameter_->getType()->getPointeeType()->getAsRecordDecl()) {
                        return false;
                    }
                    const auto element = vector->getTemplateArgs().get(0).getAsType();
                    const bool scalar = element->isIntegerType() || narrowString(element);
                    const auto* record = element->getAsCXXRecordDecl();
                    if (!scalar && (!record || !record->isAggregate() || !passiveAggregate(element))) { return false; }
                    const auto* argument = call->getArg(2)->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    if (name != "any_of") {
                        return scalar && ast_.hasSameUnqualifiedType(element, argument->getType()) &&
                            addIndexBound(*field, "equal", argument, element);
                    }
                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(argument);
                    if (!lambda || !trivialCallbackTransfer(*lambda)) { return false; }
                    const auto inspect = [&](const clang::FunctionDecl* op) {
                        if (!op->getBody() || op->getNumParams() != 1 || !op->getReturnType()->isBooleanType()) { return false; }
                        const auto* parameter = op->getParamDecl(0);
                        const auto type = parameter->getType();
                        if (type->isReferenceType() ? !type->isLValueReferenceType() ||
                            !ast_.hasSameType(type->getPointeeType(), element.withConst()) :
                            !element->isIntegerType() || !ast_.hasSameUnqualifiedType(type, element)) { return false; }
                        const auto* result = returnedExpression(op->getBody());
                        if (!result) { return false; }
                        const auto first = indexBounds_.size();
                        (void)collectionComparison(*field, element, *parameter, result);
                        if (indexBounds_.size() > first + 1) {
                            // Postings for different members do not identify the same element.
                            const auto member = indexBounds_[first].elementMember;
                            const auto otherMember = [&](const IndexBoundSource& bound) { return bound.elementMember != member; };
                            indexBounds_.erase(std::remove_if(indexBounds_.begin() + first + 1,
                                indexBounds_.end(), otherMember), indexBounds_.end());
                        }
                        if (indexBounds_.size() > first + 1) {
                            for (size_t i = first; i < indexBounds_.size(); ++i) { indexBounds_[i].quantifier = first + 1; }
                        }
                        return indexBounds_.size() != first;
                    };
                    if (!lambda->isGenericLambda()) { return inspect(lambda->getCallOperator()); }
                    const auto* pattern = plainGenericConstReference(*lambda);
                    if (!pattern) { return false; }
                    // Ranges constraints can instantiate the callback with both T& and const T&.
                    for (const auto* specialization : pattern->specializations()) {
                        if (inspect(specialization)) { return true; }
                    }
                    return false;
                }

                [[nodiscard]] bool trivialCallbackTransfer(const clang::LambdaExpr& lambda) const {
                    return std::all_of(lambda.getLambdaClass()->field_begin(), lambda.getLambdaClass()->field_end(),
                        [&](const auto* field) {
                            return field->getType()->isReferenceType() || field->getType().isTriviallyCopyableType(ast_);
                        });
                }

                // Replacing a const container iterator's reference with a scalar value
                // is safe only where the callback receives the same scalar by value.
                [[nodiscard]] clang::QualType scalarCallbackResult(const clang::Expr* expr, clang::QualType input) const {
                    expr = expr->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    const auto result = [&](const clang::FunctionDecl* function) -> clang::QualType {
                        if (function == nullptr || function->getNumParams() != 1 ||
                            !ast_.hasSameUnqualifiedType(function->getParamDecl(0)->getType(), input)) { return {}; }
                        const auto type = function->getReturnType();
                        return type->isArithmeticType() || type->isEnumeralType() ? type : clang::QualType{};
                    };
                    if (const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(expr)) {
                        if (!trivialCallbackTransfer(*lambda)) { return {}; }
                        if (const auto* pattern = lambda->getCallOperator()->getDescribedFunctionTemplate()) {
                            if (pattern->getTemplatedDecl()->getParamDecl(0)->getType()->isReferenceType()) { return {}; }
                            clang::QualType output;
                            for (const auto* op : pattern->specializations()) {
                                const auto current = result(op);
                                if (current.isNull() || (!output.isNull() && !ast_.hasSameType(current, output))) { return {}; }
                                output = current;
                            }
                            return output;
                        }
                        return result(lambda->getCallOperator());
                    }
                    return result(namedFunction(expr));
                }

                struct ScalarRange {
                    const clang::Expr* source;
                    FieldPath path;
                    clang::QualType element;
                };

                [[nodiscard]] std::optional<ScalarRange> scalarRange(const clang::Expr* expr) const {
                    expr = expr->IgnoreUnlessSpelledInSource()->IgnoreParens();
                    if (auto path = memberPath(expr)) {
                        const auto element = collectionElement(expr->getType());
                        if (!element.isNull()) { return ScalarRange{expr, std::move(*path), element}; }
                    }
                    const auto step = queryViewStep(expr);
                    if (!step || (!isQuerySlice(*step) &&
                        !oneOf(step->name, {"reverse", "filter", "transform", "take_while", "drop_while"}))) { return std::nullopt; }
                    auto range = scalarRange(step->source);
                    if (!range) { return std::nullopt; }
                    if (isQuerySlice(*step) || (step->name == "reverse" && !step->argument)) { return range; }
                    if (!step->argument) { return std::nullopt; }
                    const auto result = scalarCallbackResult(step->argument, range->element);
                    if (result.isNull()) { return std::nullopt; }
                    if (step->name == "transform") { range->element = result; }
                    return range;
                }

                [[nodiscard]] std::optional<ScalarRange> consumedRange(const clang::CXXOperatorCallExpr& call) const {
                    if (call.getOperator() != clang::OO_Call || call.getDirectCallee() == nullptr ||
                        !isSystemDeclaration(call.getDirectCallee()) || !isRangeOperation(&call) || call.getNumArgs() < 2) {
                        return std::nullopt;
                    }
                    const auto name = rangeName(call.getArg(0));
                    const bool extremum = oneOf(name, {"min", "max"});
                    if ((!extremum && !oneOf(name, {"all_of", "any_of", "none_of", "count", "count_if", "contains"})) ||
                        suppliedArgs(call) != (extremum ? 2u : 3u)) { return std::nullopt; }
                    auto range = scalarRange(call.getArg(1));
                    if (!range) { return std::nullopt; }
                    if (extremum) {
                        return range->source == call.getArg(1)->IgnoreUnlessSpelledInSource()->IgnoreParens() &&
                            range->element->isIntegerType() ? range : std::nullopt;
                    }
                    const auto* arg = call.getArg(2);
                    if (name == "count") {
                        if (!range->element->isArithmeticType() || !arg->getType()->isArithmeticType()) { return std::nullopt; }
                    }
                    else if (name == "contains") {
                        if (!range->element->isIntegerType() || !arg->getType()->isIntegerType()) { return std::nullopt; }
                    }
                    else if (scalarCallbackResult(arg, range->element).isNull()) { return std::nullopt; }
                    return range;
                }

                [[nodiscard]] static const clang::Expr* querySliceSource(const clang::Expr* expression) {
                    auto step = queryViewStep(expression);
                    while (step && isQuerySlice(*step)) {
                        expression = step->source;
                        step = queryViewStep(expression);
                    }
                    return expression->IgnoreUnlessSpelledInSource()->IgnoreParens();
                }

                struct SliceRead {
                    const clang::Expr* source;
                    FieldPath path;
                };

                bool rewriteSlice(const clang::Expr* expression, const SliceRead& slice, std::string_view accessor) {
                    auto step = queryViewStep(expression);
                    while (step && isQuerySlice(*step)) {
                        if (!collect(step->argument)) { return false; }
                        step = queryViewStep(step->source);
                    }
                    return rewriteField(*slice.source, slice.path, accessor);
                }

                [[nodiscard]] std::optional<SliceRead> consumedStringField(const clang::CXXOperatorCallExpr& call) const {
                    if (call.getOperator() != clang::OO_Call || call.getDirectCallee() == nullptr ||
                        !isSystemDeclaration(call.getDirectCallee()) || !isRangeOperation(&call) || suppliedArgs(call) != 3 ||
                        !oneOf(rangeName(call.getArg(0)), {"any_of", "all_of", "none_of", "count_if"})) { return std::nullopt; }
                    const auto* source = querySliceSource(call.getArg(1));
                    const auto* collection = querySequence(source->getType());
                    if (!collection || !narrowString(collection->getTemplateArgs().get(0).getAsType())) {
                        return std::nullopt;
                    }
                    auto path = memberPath(source);
                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call.getArg(2)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (!path || !lambda || !trivialCallbackTransfer(*lambda)) { return std::nullopt; }
                    const auto* pattern = plainGenericConstReference(*lambda);
                    const auto* prototype = lambda->getCallOperator()->getType()->getAs<clang::FunctionProtoType>();
                    if (!pattern || prototype->hasExceptionSpec() || prototype->hasTrailingReturn()) { return std::nullopt; }

                    bool checked = false;
                    for (const auto* specialization : pattern->specializations()) {
                        if (!specialization->getBody()) { continue; }
                        const auto* parameter = specialization->getParamDecl(0);
                        const auto* result = returnedExpression(specialization->getBody());
                        const auto* observer = result ? llvm::dyn_cast<clang::CXXMemberCallExpr>(result->IgnoreParenImpCasts()) : nullptr;
                        if (!narrowString(parameter->getType()->getPointeeType()) || observer == nullptr ||
                            !specialization->getReturnType()->isBooleanType() || !observer->getType()->isBooleanType() ||
                            !equivalentStringObserver(*observer, false)) { return std::nullopt; }
                        const auto* object = llvm::dyn_cast<clang::DeclRefExpr>(observer->getImplicitObjectArgument()->IgnoreParenImpCasts());
                        if (!object || object->getDecl() != parameter) { return std::nullopt; }

                        // The borrowed range changes the callback's instantiated type.
                        // Permit exactly one receiver use that has an equivalent view observer.
                        const std::unordered_set<unsigned> permitted{object->getLocation().getRawEncoding()};
                        RemainingRowUses typedUses{*parameter, permitted};
                        RemainingRowUses spelledUses{*lambda->getCallOperator()->getParamDecl(0), permitted};
                        if (!typedUses.TraverseStmt(specialization->getBody()) || !spelledUses.TraverseStmt(lambda->getBody())) {
                            return std::nullopt;
                        }
                        checked = true;
                    }
                    return checked ? std::optional{SliceRead{source, std::move(*path)}} : std::nullopt;
                }

                [[nodiscard]] bool safeElementExpression(const clang::Expr* expression, const clang::ParmVarDecl& parameter) const {
                    expression = expression->IgnoreParenImpCasts();
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expression)) {
                        return ref->getDecl() == &parameter || ref->getType()->isIntegerType();
                    }
                    if (llvm::isa<clang::IntegerLiteral, clang::CharacterLiteral, clang::CXXBoolLiteralExpr>(expression)) { return true; }
                    if (const auto* member = llvm::dyn_cast<clang::MemberExpr>(expression)) {
                        const auto* field = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                        return field && !member->isArrow() && !field->isMutable() && !field->getType()->isReferenceType() &&
                            safeElementExpression(member->getBase(), parameter);
                    }
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expression)) {
                        return (binary->isComparisonOp() || binary->isLogicalOp()) &&
                            binary->getLHS()->getType()->isIntegerType() && binary->getRHS()->getType()->isIntegerType() &&
                            safeElementExpression(binary->getLHS(), parameter) && safeElementExpression(binary->getRHS(), parameter);
                    }
                    const auto* call = llvm::dyn_cast<clang::CXXMemberCallExpr>(expression);
                    if (!call || !call->getMethodDecl() || !call->getImplicitObjectArgument() ||
                        !safeElementExpression(call->getImplicitObjectArgument(), parameter)) { return false; }
                    const auto* method = call->getMethodDecl();
                    return equivalentStringObserver(*call, false) ||
                        (isSystemDeclaration(method) && call->getNumArgs() == 0 &&
                         isStandardRecord(method->getParent()) && oneOf(method->getNameAsString(), {"empty", "size", "has_value"}));
                }

                [[nodiscard]] std::optional<SliceRead> consumedElementField(const clang::CXXOperatorCallExpr& call) const {
                    if (!isDirectQuantifier(call) || suppliedArgs(call) != 3) { return std::nullopt; }
                    const auto* source = querySliceSource(call.getArg(1));
                    const auto* container = defaultVector(source->getType());
                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call.getArg(2)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (!container || !lambda || !trivialCallbackTransfer(*lambda)) { return std::nullopt; }
                    const auto element = container->getTemplateArgs().get(0).getAsType();
                    const auto* record = element->getAsCXXRecordDecl();
                    if (!record || narrowString(element) || !passiveAggregate(element)) { return std::nullopt; }
                    const auto read = [&](const clang::FunctionDecl* op) {
                        if (op->getNumParams() != 1 || !op->getBody()) { return false; }
                        const auto* parameter = op->getParamDecl(0);
                        const auto type = parameter->getType();
                        const auto* result = returnedExpression(op->getBody());
                        return type->isLValueReferenceType() && ast_.hasSameType(type->getPointeeType(), element.withConst()) &&
                            result && result->getType()->isBooleanType() && safeElementExpression(result, *parameter);
                    };
                    if (lambda->isGenericLambda()) {
                        const auto* pattern = plainGenericConstReference(*lambda);
                        if (!pattern || pattern->spec_begin() == pattern->spec_end() ||
                            !std::ranges::all_of(pattern->specializations(), read)) { return std::nullopt; }
                    }
                    else if (!read(lambda->getCallOperator())) { return std::nullopt; }
                    auto path = memberPath(source, true);
                    return path ? std::optional{SliceRead{source, std::move(*path)}} : std::nullopt;
                }

                [[nodiscard]] std::optional<bool> rewriteElementRecord(const clang::CXXOperatorCallExpr& call) {
                    if (!isDirectQuantifier(call) || suppliedArgs(call) != 3) { return std::nullopt; }
                    const auto* source = querySliceSource(call.getArg(1));
                    const auto* container = querySequence(source->getType());
                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call.getArg(2)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (!container || !lambda || !trivialCallbackTransfer(*lambda) || referencesParameter(lambda)) { return std::nullopt; }
                    const auto element = container->getTemplateArgs().get(0).getAsType();
                    const auto* record = element->getAsCXXRecordDecl();
                    if (!record || !record->isAggregate() || !passiveAggregate(element)) { return std::nullopt; }
                    const auto path = memberPath(source, true);
                    if (!path) { return std::nullopt; }
                    const auto* method = lambda->getCallOperator();
                    const auto hasElementParameter = [&](const clang::CXXMethodDecl* candidate) {
                        return candidate && candidate->getNumParams() == 1 && candidate->getBody() &&
                            ast_.hasSameType(candidate->getParamDecl(0)->getType(), ast_.getLValueReferenceType(element.withConst())) &&
                            candidate->getReturnType()->isBooleanType() && returnedExpression(candidate->getBody());
                    };
                    if (lambda->isGenericLambda()) {
                        const auto* pattern = plainGenericConstReference(*lambda);
                        if (!pattern) { return std::nullopt; }
                        method = nullptr;
                        for (const auto* specialization : pattern->specializations()) {
                            const auto* candidate = llvm::dyn_cast<clang::CXXMethodDecl>(specialization);
                            if (hasElementParameter(candidate)) { method = candidate; break; }
                        }
                    }
                    if (!hasElementParameter(method)) { return std::nullopt; }
                    RawLambda child{ast_, *lambda, method, element.getAsString()};
                    // The outer validator has already checked this callback. The
                    // child analysis checks field uses against its own parameter.
                    if (!child.analyze(PredicateEffects{}, true)) { return std::nullopt; }
                    const auto* body = lambda->getBody();
                    const auto parameter = fileRange(lambda->getCallOperator()->getParamDecl(0)->getSourceRange());
                    const auto begin = fileRange({body->getBeginLoc(), body->getBeginLoc()});
                    const auto end = fileRange({body->getEndLoc(), body->getEndLoc()});
                    if (parameter.isInvalid() || begin.isInvalid() || end.isInvalid()) { return std::nullopt; }
                    for (auto& edit : child.edits_) {
                        if (edit.range.getBegin() == parameter.getBegin() && edit.range.getEnd() == parameter.getEnd()) { continue; }
                        if (!addEdit(edit.range, std::move(edit.text))) { return false; }
                    }
                    return rewriteSlice(call.getArg(1), SliceRead{source, std::move(*path)}, ".elementRecordRange()") &&
                        addEdit(parameter, "const auto& __akkara_aot_element") &&
                        addEdit(begin, "{ return ::akkaradb::query::detail::withAotElement(__akkara_aot_element, "
                            "[&](const auto& " + child.parameter_->getNameAsString() + ") { " + child.fieldDeclarations()) &&
                        addEdit(end, " }); }");
                }

                [[nodiscard]] static bool standardComponentOwner(const clang::Expr& object,
                    std::initializer_list<llvm::StringRef> names) {
                    const auto* record = object.getType()->getAsCXXRecordDecl();
                    return record && isSystemDeclaration(record) && isStandardRecord(record) && oneOf(record->getName(), names);
                }

                std::optional<bool> rewriteScalarComponent(const clang::Expr& expression) {
                    const auto apply = [&](const clang::Expr* object, std::string suffix) -> std::optional<bool> {
                        if (auto path = memberPath(object)) { return rewriteField(expression, *path, suffix); }
                        return std::nullopt;
                    };
                    if (const auto* member = llvm::dyn_cast<clang::MemberExpr>(&expression)) {
                        const auto* field = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                        if (field && !member->isArrow() && isSystemDeclaration(field) &&
                            standardComponentOwner(*member->getBase(), {"pair"}) &&
                            oneOf(field->getName(), {"first", "second"})) {
                            return apply(member->getBase(), field->getName() == "first" ?
                                ".template component<0>()" : ".template component<1>()");
                        }
                    }
                    const auto* call = llvm::dyn_cast<clang::CallExpr>(&expression);
                    if (!call || !call->getDirectCallee() || !isSystemDeclaration(call->getDirectCallee())) {
                        return std::nullopt;
                    }
                    if (const auto* method = llvm::dyn_cast<clang::CXXMemberCallExpr>(call);
                        method && method->getNumArgs() == 0 && method->getMethodDecl()->getNameAsString() == "value" &&
                        standardComponentOwner(*method->getImplicitObjectArgument(), {"optional"})) {
                        return apply(method->getImplicitObjectArgument(), ".template optionalValue<true>()");
                    }
                    if (const auto* operation = llvm::dyn_cast<clang::CXXOperatorCallExpr>(call);
                        operation && operation->getOperator() == clang::OO_Star && operation->getNumArgs() == 1 &&
                        standardComponentOwner(*operation->getArg(0), {"optional"})) {
                        return apply(operation->getArg(0), ".template optionalValue<false>()");
                    }
                    const auto* callee = call->getDirectCallee();
                    const auto* args = callee->getTemplateSpecializationArgs();
                    if (callee->getIdentifier() && callee->getName() == "get" && callee->isInStdNamespace() &&
                        call->getNumArgs() == 1 && args && args->size() > 0 &&
                        args->get(0).getKind() == clang::TemplateArgument::Integral &&
                        standardComponentOwner(*call->getArg(0), {"pair", "tuple"})) {
                        return apply(call->getArg(0), ".template component<" +
                            std::to_string(args->get(0).getAsIntegral().getLimitedValue()) + ">()");
                    }
                    return std::nullopt;
                }

                [[nodiscard]] std::optional<FieldPath> subscriptedField(const clang::CXXOperatorCallExpr& call) const {
                    if (call.getOperator() != clang::OO_Subscript || call.getNumArgs() != 2 || call.getDirectCallee() == nullptr ||
                        !isSystemDeclaration(call.getDirectCallee()) || collectionElement(call.getArg(0)->getType()).isNull() ||
                        !call.getArg(1)->getType()->isIntegerType()) { return std::nullopt; }
                    return memberPath(call.getArg(0));
                }

                [[nodiscard]] auto comparedRangeFind(const clang::CXXOperatorCallExpr& comparison) const
                    -> std::optional<std::pair<const clang::CXXOperatorCallExpr*, const clang::CXXMemberCallExpr*>> {
                    if (comparison.getNumArgs() != 2 || comparison.getDirectCallee() == nullptr ||
                        !isSystemDeclaration(comparison.getDirectCallee()) ||
                        (comparison.getOperator() != clang::OO_EqualEqual && comparison.getOperator() != clang::OO_ExclaimEqual)) {
                        return std::nullopt;
                    }
                    for (unsigned side = 0; side != 2; ++side) {
                        const auto* find = llvm::dyn_cast<clang::CXXOperatorCallExpr>(comparison.getArg(side)->IgnoreUnlessSpelledInSource());
                        const auto* end = llvm::dyn_cast<clang::CXXMemberCallExpr>(comparison.getArg(1 - side)->IgnoreUnlessSpelledInSource());
                        if (find == nullptr || end == nullptr || find->getOperator() != clang::OO_Call ||
                            find->getDirectCallee() == nullptr || !isSystemDeclaration(find->getDirectCallee()) ||
                            !isRangeOperation(find) || suppliedArgs(*find) != 3 ||
                            end->getMethodDecl() == nullptr || !isSystemDeclaration(end->getMethodDecl()) ||
                            !oneOf(end->getMethodDecl()->getNameAsString(), {"end", "cend"}) || end->getNumArgs() != 0) { continue; }
                        const auto* source = find->getArg(1)->IgnoreUnlessSpelledInSource();
                        const auto* last = end->getImplicitObjectArgument()->IgnoreUnlessSpelledInSource();
                        const auto field = memberPath(source);
                        const auto endField = memberPath(last);
                        if (!field || !endField || field->fields != endField->fields) { continue; }
                        return std::pair{find, end};
                    }
                    return std::nullopt;
                }

                // Both iterators remain inside this comparison and come from the same field.
                [[nodiscard]] std::optional<bool> rewriteConsumedFind(const clang::CXXOperatorCallExpr& comparison) {
                    const auto lookup = comparedRangeFind(comparison);
                    if (!lookup) { return std::nullopt; }
                    const auto [find, end] = *lookup;
                    const auto name = rangeName(find->getArg(0));
                    if (!oneOf(name, {"find", "find_if", "find_if_not"})) { return std::nullopt; }
                    const auto* source = find->getArg(1)->IgnoreUnlessSpelledInSource();
                    const auto* last = end->getImplicitObjectArgument()->IgnoreUnlessSpelledInSource();
                    const auto type = collectionElement(source->getType());
                    if (type.isNull()) { return std::nullopt; }
                    if (name == "find") {
                        if (!type->isArithmeticType() || !find->getArg(2)->getType()->isArithmeticType()) { return std::nullopt; }
                    }
                    else if (scalarCallbackResult(find->getArg(2), type).isNull()) { return std::nullopt; }
                    const auto field = memberPath(source);
                    const auto endField = memberPath(last);
                    const bool cend = end->getMethodDecl()->getName() == "cend";
                    return rewriteField(*source, *field, ".range()") &&
                        (cend ? rewriteField(*end->getCallee()->IgnoreParenImpCasts(), *endField, ".range().end") :
                            rewriteField(*last, *endField, ".range()")) && collect(find->getArg(2));
                }

                bool collect(const clang::Expr* expr, const clang::Expr* rangeSource = nullptr, bool signOnly = false,
                    bool builtinScalarOperand = false) {
                    if (const auto* ref = llvm::dyn_cast<clang::DeclRefExpr>(expr)) {
                        return ref->getDecl() != parameter_ || fallback("predicate uses the whole entity");
                    }
                    if (llvm::isa<clang::LambdaExpr, clang::CXXNoexceptExpr, clang::UnaryExprOrTypeTraitExpr,
                            clang::CXXTypeidExpr>(expr)) {
                        return !referencesParameter(expr) || fallback("nested callback or type expression needs the original entity");
                    }
                    if (const auto* unary = llvm::dyn_cast<clang::UnaryOperator>(expr)) {
                        if (unary->getOpcode() == clang::UO_AddrOf) { return !referencesParameter(expr); }
                    }
                    if (const auto comparison = rewriteBorrowedStringComparison(*expr)) { return *comparison; }
                    if (const auto* comparison = llvm::dyn_cast<clang::BinaryOperator>(expr);
                        comparison != nullptr && comparison->isComparisonOp()) {
                        // String compare() guarantees the sign of its result. Keep
                        // the original string implementation when magnitude matters.
                        const auto compareWithZero = [&](const clang::Expr* operand, const clang::Expr* other) -> std::optional<bool> {
                            const auto* zero = llvm::dyn_cast<clang::IntegerLiteral>(other->IgnoreParenImpCasts());
                            const auto* call = llvm::dyn_cast<clang::CXXMemberCallExpr>(operand->IgnoreParenImpCasts());
                            if (zero == nullptr || !zero->getValue().isZero() || call == nullptr || call->getMethodDecl() == nullptr ||
                                call->getMethodDecl()->getNameAsString() != "compare") { return std::nullopt; }
                            return collect(call, rangeSource, true);
                        };
                        if (const auto handled = compareWithZero(comparison->getLHS(), comparison->getRHS())) { return *handled; }
                        if (const auto handled = compareWithZero(comparison->getRHS(), comparison->getLHS())) { return *handled; }
                    }
                    if (const auto* cast = llvm::dyn_cast<clang::ImplicitCastExpr>(expr);
                        builtinScalarOperand && cast != nullptr && cast->getCastKind() == clang::CK_LValueToRValue &&
                            cast->getType()->isArithmeticType()) {
                        if (const auto component = rewriteScalarComponent(*cast->getSubExpr()->IgnoreParens())) {
                            return *component;
                        }
                        if (const auto* slot = llvm::dyn_cast<clang::CXXOperatorCallExpr>(cast->getSubExpr()->IgnoreParens())) {
                            if (auto path = subscriptedField(*slot)) {
                                return rewriteField(*slot->getArg(0)->IgnoreUnlessSpelledInSource(), *path, ".range()") &&
                                    collect(slot->getArg(1));
                            }
                        }
                    }
                    if (const auto* call = llvm::dyn_cast<clang::CXXMemberCallExpr>(expr)) {
                        const auto* object = call->getImplicitObjectArgument();
                        if (const auto* method = call->getMethodDecl(); method != nullptr && object != nullptr && isSystemDeclaration(method)) {
                            if (equivalentStringObserver(*call, signOnly)) {
                                if (auto path = memberPath(object)) {
                                    return rewriteField(*object->IgnoreUnlessSpelledInSource(), *path, ".stringView()") &&
                                        std::all_of(call->arg_begin(), call->arg_end(), [&](const auto* arg) { return collect(arg); });
                                }
                                const auto* substr = llvm::dyn_cast<clang::CXXMemberCallExpr>(object->IgnoreUnlessSpelledInSource());
                                if (substr != nullptr && substr->getMethodDecl() != nullptr &&
                                    substr->getMethodDecl()->getNameAsString() == "substr" && isSystemDeclaration(substr->getMethodDecl()) &&
                                    narrowString(substr->getImplicitObjectArgument()->getType()) &&
                                    std::all_of(substr->arg_begin(), substr->arg_end(), plainStringArgument)) {
                                    if (auto path = memberPath(substr->getImplicitObjectArgument())) {
                                        return rewriteField(*substr->getCallee()->IgnoreParenImpCasts(), *path, ".slice") &&
                                            std::all_of(substr->arg_begin(), substr->arg_end(), [&](const auto* arg) { return collect(arg); }) &&
                                            std::all_of(call->arg_begin(), call->arg_end(), [&](const auto* arg) { return collect(arg); });
                                    }
                                }
                            }
                            if (call->getNumArgs() == 0 && isStandardRecord(method->getParent()) &&
                                ((oneOf(method->getParent()->getName(), {"vector", "array"}) &&
                                    oneOf(method->getNameAsString(), {"size", "empty"})) ||
                                    (method->getParent()->getName() == "optional" && method->getNameAsString() == "has_value"))) {
                                if (auto path = memberPath(object)) { return rewriteField(*object->IgnoreUnlessSpelledInSource(), *path, ""); }
                            }
                        }
                    }
                    if (const auto* call = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expr)) {
                        if (const auto search = rewriteConsumedFind(*call)) { return *search; }
                        if (const auto optimized = consumedRange(*call)) {
                            return collect(call->getArg(1), optimized->source) &&
                                (suppliedArgs(*call) == 2 || collect(call->getArg(2)));
                        }
                        if (const auto strings = consumedStringField(*call)) {
                            return rewriteSlice(call->getArg(1), *strings, ".stringRange()") && collect(call->getArg(2));
                        }
                        if (const auto rawElements = rewriteElementRecord(*call)) { return *rawElements; }
                        if (const auto elements = consumedElementField(*call)) {
                            return rewriteSlice(call->getArg(1), *elements, ".elementRange()") && collect(call->getArg(2));
                        }
                        if (call->isPRValue()) {
                            if (auto path = subscriptedField(*call)) {
                                return rewriteField(*call->getArg(0)->IgnoreUnlessSpelledInSource(), *path, ".range()") &&
                                    collect(call->getArg(1));
                            }
                        }
                    }
                    if (const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr)) {
                        if (auto path = memberPath(member)) {
                            return rewriteField(*member, *path, member == rangeSource ? ".range()" : ".get()");
                        }
                    }
                    // An lvalue-to-rvalue conversion alone does not rule out overload
                    // resolution at the use site. Only propagate through built-in scalar
                    // operators and their implicit conversions or parentheses.
                    bool scalarChildren = builtinScalarOperand && llvm::isa<clang::ImplicitCastExpr, clang::ParenExpr>(expr);
                    if (const auto* binary = llvm::dyn_cast<clang::BinaryOperator>(expr)) {
                        scalarChildren = binary->getOpcode() != clang::BO_Comma &&
                            binary->getLHS()->IgnoreParenImpCasts()->getType()->isArithmeticType() &&
                            binary->getRHS()->IgnoreParenImpCasts()->getType()->isArithmeticType();
                    }
                    for (const auto* child : expr->children()) {
                        if (child == nullptr) { continue; }
                        const auto* subExpr = llvm::dyn_cast<clang::Expr>(child);
                        if (subExpr == nullptr || !collect(subExpr, rangeSource, false, scalarChildren)) { return false; }
                    }
                    return true;
                }

                const clang::ASTContext& ast_;
                const clang::LambdaExpr& lambda_;
                const clang::CXXMethodDecl* op_;
                const clang::ParmVarDecl* parameter_;
                std::string genericEntityType_;
                unsigned parameterIndex_;
                const clang::CXXRecordDecl* entity_ = nullptr;
                clang::CharSourceRange range_;
                std::vector<Fields> fields_;
                std::unordered_set<unsigned> rewrittenUses_;
                std::vector<Edit> edits_;
                std::string prefix_;
                std::string indexCode_;
                std::vector<IndexBoundSource> indexBounds_;
                bool guardsOnly_ = false;
                bool hasReferenceCapture_ = false;
                llvm::StringRef fallbackReason_;
        };

        class QueryCallVisitor final : public clang::RecursiveASTVisitor<QueryCallVisitor> {
            public:
                QueryCallVisitor(clang::ASTContext& context, clang::Rewriter* rewriter, bool dump)
                    : context_{context}, rewriter_{rewriter}, dump_{dump} {}

                bool VisitCXXMemberCallExpr(clang::CXXMemberCallExpr* call) {
                    const auto* method = call->getMethodDecl();
                    if ((!rewriter_ && !dump_) || method == nullptr) { return true; }
                    const auto name = method->getNameAsString();
                    const auto* owner = method->getParent();
                    if (isPackedTable(owner) && ((call->getNumArgs() == 2 && oneOf(name, {"join", "leftJoin", "semiJoin", "antiJoin"})) ||
                        (call->getNumArgs() == 3 && oneOf(name, {"rightJoin", "fullJoin"})))) {
                        return visitJoin(*call, *owner, name == "join");
                    }
                    const bool distinct = name == "distinct";
                    const bool order = name == "orderBy" || name == "thenBy";
                    const bool top = name == "topK";
                    const bool group = name == "groupBy" || name == "groupReduce";
                    const auto argc = group ? (name == "groupBy" ? 5u : 6u) : distinct ? 4u : top ? 3u : order ? 2u : 1u;
                    if (call->getNumArgs() != argc) { return true; }
                    const bool select = oneOf(name, {"select", "explainAnalyzeSelect"});
                    const bool projection = distinct || order || top || group || select || oneOf(name, {"sum", "average", "min", "max"});
                    const auto* table = name == "query" ? owner :
                        ((name == "where" || projection) && oneOf(owner->getName(), {"QueryView", "BasicQueryView"}) ?
                            llvm::dyn_cast<clang::CXXRecordDecl>(owner->getDeclContext()) : nullptr);
                    const auto* ordered = name == "thenBy" && owner->getName() == "OrderedQuery" &&
                        inNamespace(owner->getDeclContext(), "akkaradb::query::detail") ?
                        llvm::dyn_cast<clang::ClassTemplateSpecializationDecl>(owner) : nullptr;
                    if (!isPackedTable(table) && !ordered) { return true; }

                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call->getArg(top ? 1 : 0)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (lambda == nullptr || lambda->getCallOperator()->getNumParams() != 1 ||
                        !visited_.insert(lambda->getBeginLoc().getRawEncoding()).second) { return true; }
                    PredicateValidation validation{context_};
                    const auto entity = ordered ? ordered->getTemplateArgs().get(1).getAsType() : tableEntity(*table);
                    if (!validation.validate(*lambda, entity, projection)) {
                        if (order || top || group) { return true; }
                        auto& diagnostics = context_.getDiagnostics();
                        const auto id = diagnostics.getCustomDiagID(clang::DiagnosticsEngine::Error,
                            "AkkaraDB query predicate must be read-only: %0");
                        diagnostics.Report(validation.failureLocation(), id) << validation.failureReason();
                        return true;
                    }

                    auto [specialization, genericEntityType] = name == "query" ?
                        genericQueryEntity(*call, *lambda, entity) : GenericQueryEntity{};
                    RawLambda lowering{context_, *lambda, specialization, std::move(genericEntityType)};
                    const auto& effects = validation.effects();
                    const bool generated = lowering.analyze(effects, projection, false,
                        select || order || top || oneOf(name, {"sum", "average", "min", "max"}));
                    if (dump_) {
                        auto& diagnostics = context_.getDiagnostics();
                        const auto id = diagnostics.getCustomDiagID(clang::DiagnosticsEngine::Remark,
                            "AkkaraDB query accepted: %0, read_only=yes, may_throw=%1, observes_external_state=%2, "
                            "requires_decoded_entity=%3, may_borrow_row_storage=%4, safe_to_elide=%5, %6");
                        const auto detail = !generated ? lowering.fallbackReason() :
                            lowering.hasIndexBounds() ? "leading index bounds extracted" :
                            lowering.hasReferenceCapture() ? "reference capture disables index bounds" : "no safe leading index bounds";
                        diagnostics.Report(lambda->getBeginLoc(), id) << (generated ? "aot_raw" : "aot_decoded")
                            << (effects.mayThrow ? "yes" : "no") << (effects.observesExternalState ? "yes" : "no")
                            << (effects.requiresDecodedEntity ? "yes" : "no") << (effects.borrowsRowStorage ? "yes" : "no")
                            << (generated && lowering.safeToElide() ? "yes" : "no") << detail;
                    }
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
                struct GenericQueryEntity {
                    const clang::CXXMethodDecl* specialization = nullptr;
                    std::string entityType;
                };

                [[nodiscard]] std::string spelledTableEntity(const clang::Expr& expression) const {
                    // Name a local or aliased entity through its original table variable.
                    const auto* receiver = llvm::dyn_cast<clang::DeclRefExpr>(expression.IgnoreParenImpCasts());
                    if (!receiver || !llvm::isa<clang::VarDecl>(receiver->getDecl()) ||
                        receiver->getBeginLoc().isMacroID() || receiver->getEndLoc().isMacroID()) { return {}; }
                    const auto table = clang::Lexer::getSourceText(clang::CharSourceRange::getTokenRange(receiver->getSourceRange()),
                        context_.getSourceManager(), context_.getLangOpts());
                    return table.empty() ? std::string{} : "::std::remove_cvref_t<decltype((" + table.str() + "))>::Entity";
                }

                [[nodiscard]] GenericQueryEntity genericQueryEntity(const clang::CXXMemberCallExpr& call,
                    const clang::LambdaExpr& lambda, clang::QualType entity) const {
                    if (!lambda.isGenericLambda() || entity.isNull()) { return {}; }
                    const auto* templ = plainGenericConstReference(lambda);
                    if (!templ) { return {}; }

                    const auto entityType = spelledTableEntity(*call.getImplicitObjectArgument());
                    if (entityType.empty()) { return {}; }

                    for (const auto* specialization : templ->specializations()) {
                        const auto type = specialization->getParamDecl(0)->getType();
                        if (specialization->getBody() == nullptr || !type->isLValueReferenceType() ||
                            !context_.hasSameType(type->getPointeeType(), entity.withConst())) { continue; }
                        return {llvm::cast<clang::CXXMethodDecl>(specialization), "typename " + entityType};
                    }
                    return {};
                }

                [[nodiscard]] static bool isPackedTable(const clang::CXXRecordDecl* record) {
                    if (record == nullptr || record->getName() != "PackedTable") { return false; }
                    const auto* ns = llvm::dyn_cast<clang::NamespaceDecl>(record->getDeclContext());
                    return ns && ns->getQualifiedNameAsString() == "akkaradb";
                }

                [[nodiscard]] clang::QualType tableEntity(const clang::CXXRecordDecl& table) const {
                    if (const auto* definition = table.getDefinition()) {
                        for (const auto* member : definition->lookup(&context_.Idents.get("Entity"))) {
                            if (const auto* alias = llvm::dyn_cast<clang::TypedefNameDecl>(member)) { return alias->getUnderlyingType(); }
                        }
                    }
                    return {};
                }

                [[nodiscard]] static const clang::FieldDecl* joinField(const clang::Expr* expr, const clang::ParmVarDecl& param) {
                    const auto* member = llvm::dyn_cast<clang::MemberExpr>(expr->IgnoreParenImpCasts());
                    if (!member || member->isArrow()) { return nullptr; }
                    const auto* base = llvm::dyn_cast<clang::DeclRefExpr>(member->getBase()->IgnoreParenImpCasts());
                    const auto* field = llvm::dyn_cast<clang::FieldDecl>(member->getMemberDecl());
                    const auto* entity = param.getType().getNonReferenceType()->getAsCXXRecordDecl();
                    return base && base->getDecl() == &param && field && !field->isBitField() && !field->isMutable() &&
                        !field->getType()->isReferenceType() && !field->getType().isVolatileQualified() &&
                        field->getIdentifier() && entity &&
                        entity->getCanonicalDecl() == field->getParent()->getCanonicalDecl() ? field : nullptr;
                }

                [[nodiscard]] bool matchesJoinEntity(const clang::ParmVarDecl& parameter, clang::QualType entity) const {
                    const auto type = parameter.getType()->getPointeeType();
                    return !entity.isNull() && parameter.getType()->isLValueReferenceType() &&
                        type.isConstQualified() && !type.isVolatileQualified() && context_.hasSameUnqualifiedType(type, entity);
                }

                [[nodiscard]] static std::pair<const clang::Expr*, const clang::Expr*> leadingJoinOperands(const clang::Stmt* body) {
                    const auto* block = llvm::dyn_cast_or_null<clang::CompoundStmt>(body);
                    if (!block || block->body_empty()) { return {}; }
                    const auto* first = block->body_front();
                    const auto* expression = returnedExpression(first);
                    auto expected = clang::BO_EQ;
                    if (expression) {
                        while (const auto* conjunction = llvm::dyn_cast<clang::BinaryOperator>(expression->IgnoreParenImpCasts())) {
                            if (conjunction->getOpcode() != clang::BO_LAnd) { break; }
                            expression = conjunction->getLHS();
                        }
                    }
                    else {
                        const auto* branch = llvm::dyn_cast<clang::IfStmt>(first);
                        if (!branch || branch->isConstexpr() || branch->getInit() || branch->getConditionVariable() ||
                            branch->getElse() || !branch->getCond()) { return {}; }
                        const auto* reject = returnedExpression(branch->getThen());
                        const auto* literal = reject ? llvm::dyn_cast<clang::CXXBoolLiteralExpr>(reject->IgnoreParenImpCasts()) : nullptr;
                        if (!literal || literal->getValue()) { return {}; }
                        expression = branch->getCond();
                        expected = clang::BO_NE;
                        const auto* negated = llvm::dyn_cast<clang::UnaryOperator>(expression->IgnoreParenImpCasts());
                        if (negated && negated->getOpcode() == clang::UO_LNot) {
                            expression = negated->getSubExpr();
                            expected = clang::BO_EQ;
                        }
                    }

                    expression = expression->IgnoreParenImpCasts();
                    if (const auto* comparison = llvm::dyn_cast<clang::BinaryOperator>(expression)) {
                        if (comparison->getOpcode() == expected &&
                            comparison->getLHS()->IgnoreParenImpCasts()->getType()->isIntegerType() &&
                            comparison->getRHS()->IgnoreParenImpCasts()->getType()->isIntegerType()) {
                            return {comparison->getLHS(), comparison->getRHS()};
                        }
                        return {};
                    }
                    const auto* operation = llvm::dyn_cast<clang::CXXOperatorCallExpr>(expression);
                    if (const auto* rewritten = llvm::dyn_cast<clang::CXXRewrittenBinaryOperator>(expression)) {
                        const auto form = rewritten->getDecomposedForm();
                        if (form.Opcode != expected) { return {}; }
                        operation = llvm::dyn_cast<clang::CXXOperatorCallExpr>(form.InnerBinOp->IgnoreParenImpCasts());
                        expected = clang::BO_EQ;
                    }
                    const auto opcode = expected == clang::BO_EQ ? clang::OO_EqualEqual : clang::OO_ExclaimEqual;
                    if (!operation || operation->getOperator() != opcode || operation->getNumArgs() != 2) { return {}; }
                    const auto* callee = operation->getDirectCallee();
                    if (!callee || !callee->isInStdNamespace() || !isSystemDeclaration(callee)) { return {}; }
                    return isDefaultNarrowString(operation->getArg(0)->getType()) &&
                        isDefaultNarrowString(operation->getArg(1)->getType()) ?
                        std::pair{operation->getArg(0), operation->getArg(1)} : std::pair<const clang::Expr*, const clang::Expr*>{};
                }

                struct JoinGuard {
                    std::string keys;
                    std::string rawIndex;
                };

                [[nodiscard]] JoinGuard leadingJoinGuard(const clang::CXXMethodDecl& op,
                    const std::string& genericLeft = {}, const std::string& genericRight = {}) const {
                    const auto [first, second] = leadingJoinOperands(op.getBody());
                    if (!first || !second) { return {}; }
                    const auto& leftParam = *op.getParamDecl(0);
                    const auto& rightParam = *op.getParamDecl(1);
                    const auto* lhs = joinField(first, leftParam);
                    const auto* rhs = joinField(second, rightParam);
                    if (!lhs || !rhs) {
                        lhs = joinField(second, leftParam);
                        rhs = joinField(first, rightParam);
                    }
                    if (!lhs || !rhs || !context_.hasSameType(lhs->getType(), rhs->getType()) ||
                        (lhs->getType()->isIntegerType() && context_.getIntWidth(lhs->getType()) > 64)) { return {}; }

                    const auto fieldPointer = [&](const clang::ParmVarDecl& param, const clang::FieldDecl& field) {
                        const auto type = param.getTypeSourceInfo()->getTypeLoc().getAs<clang::LValueReferenceTypeLoc>();
                        if (!type) { return std::string{}; }
                        const auto range = type.getPointeeLoc().getSourceRange();
                        if (range.getBegin().isMacroID() || range.getEnd().isMacroID()) { return std::string{}; }
                        const auto text = clang::Lexer::getSourceText(clang::CharSourceRange::getTokenRange(range),
                            context_.getSourceManager(), context_.getLangOpts());
                        return text.empty() ? std::string{} : "&::std::remove_cv_t<" + text.str() + ">::" + field.getNameAsString();
                    };
                    const auto left = genericLeft.empty() ? fieldPointer(leftParam, *lhs) : "&" + genericLeft + "::" + lhs->getNameAsString();
                    const auto right = genericRight.empty() ? fieldPointer(rightParam, *rhs) : "&" + genericRight + "::" + rhs->getNameAsString();
                    if (left.empty() || right.empty()) { return {}; }
                    const auto* record = llvm::dyn_cast<clang::CXXRecordDecl>(lhs->getParent());
                    const auto rawIndex = record && record->isAggregate() && !record->isUnion() && record->getNumBases() == 0 &&
                        !lhs->getType().isConstQualified() ?
                        ", " + std::to_string(lhs->getFieldIndex()) : "";
                    return {left + ", " + right, rawIndex};
                }

                bool visitJoin(const clang::CXXMemberCallExpr& call, const clang::CXXRecordDecl& owner, bool innerJoin) {
                    const auto* right = call.getArg(0)->getType()->getAsCXXRecordDecl();
                    const auto* lambda = llvm::dyn_cast<clang::LambdaExpr>(call.getArg(1)->IgnoreUnlessSpelledInSource()->IgnoreParens());
                    if (!isPackedTable(right) || !lambda || lambda->getCallOperator()->getNumParams() != 2) { return true; }

                    const auto leftEntity = tableEntity(owner);
                    const auto rightEntity = tableEntity(*right);
                    const auto* op = lambda->getCallOperator();
                    const auto matchesEntities = [&](const clang::FunctionDecl& candidate) {
                        return matchesJoinEntity(*candidate.getParamDecl(0), leftEntity) &&
                            matchesJoinEntity(*candidate.getParamDecl(1), rightEntity);
                    };
                    if ((!lambda->isGenericLambda() && !matchesEntities(*op)) ||
                        !visited_.insert(lambda->getBeginLoc().getRawEncoding()).second) { return true; }

                    PredicateValidation validation{context_};
                    if (!validation.validate(*lambda, {}, false)) {
                        // These entry points also accept ordinary C++ callables when validation is unavailable.
                        if (innerJoin) {
                            auto& diagnostics = context_.getDiagnostics();
                            const auto id = diagnostics.getCustomDiagID(clang::DiagnosticsEngine::Error,
                                "AkkaraDB query predicate must be read-only: %0");
                            diagnostics.Report(validation.failureLocation(), id) << validation.failureReason();
                        }
                        return true;
                    }
                    const clang::CXXMethodDecl* specialization = nullptr;
                    if (const auto* generic = plainGenericConstReference(*lambda, 2)) {
                        for (const auto* candidate : generic->specializations()) {
                            if (candidate->getBody() && matchesEntities(*candidate)) {
                                specialization = llvm::cast<clang::CXXMethodDecl>(candidate);
                                break;
                            }
                        }
                    }

                    const auto* member = llvm::dyn_cast<clang::MemberExpr>(call.getCallee()->IgnoreParenImpCasts());
                    JoinGuard guard;
                    if (innerJoin && member && !member->getMemberLoc().isMacroID() &&
                        !member->hasTemplateKeyword() && !member->hasExplicitTemplateArgs()) {
                        if (!lambda->isGenericLambda()) { guard = leadingJoinGuard(*op); }
                        else if (specialization) {
                            const auto leftType = spelledTableEntity(*call.getImplicitObjectArgument());
                            const auto rightType = spelledTableEntity(*call.getArg(0));
                            if (!leftType.empty() && !rightType.empty()) {
                                guard = leadingJoinGuard(*specialization, leftType, rightType);
                            }
                        }
                    }
                    RawLambda leftScope{context_, *lambda, specialization, {}};
                    RawLambda rightScope{context_, *lambda, specialization, {}, 1};
                    const auto& effects = validation.effects();
                    const bool raw = leftScope.analyze(effects, false, true) && rightScope.analyze(effects, false, true) &&
                        (leftScope.hasFields() || rightScope.hasFields()) && leftScope.disjointJoinEdits(rightScope);

                    if (dump_) {
                        auto& diagnostics = context_.getDiagnostics();
                        const auto id = diagnostics.getCustomDiagID(clang::DiagnosticsEngine::Remark,
                            "AkkaraDB JOIN accepted: %0, %1");
                        diagnostics.Report(lambda->getBeginLoc(), id) << (raw ? "aot_raw" : "aot_decoded")
                            << (guard.keys.empty() ? "no safe leading equality extracted" : "leading equality extracted");
                    }
                    if (!rewriter_) { return true; }
                    if (!guard.keys.empty() &&
                        rewriter_->ReplaceText(member->getMemberLoc(), 4, "template joinOn<" + guard.keys + guard.rawIndex + ">")) {
                        diagnose(member->getMemberLoc(), "could not rewrite join guard");
                        return true;
                    }
                    if (raw && !leftScope.applyJoin(*rewriter_, rightScope, guard.keys.empty() ? "nullptr, nullptr" : guard.keys)) {
                        diagnose(lambda->getBeginLoc(), "could not rewrite Raw JOIN predicate");
                        return true;
                    }
                    if (raw || !guard.keys.empty()) { ++rewriteCount_; }
                    return true;
                }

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
